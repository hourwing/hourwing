//! PromQL duration expressions are evaluated in seconds against the outer query.
use super::{duration_ms, number, Expr, Parser, Timing, MAX_DEPTH};
use crate::{Error, Result};
use std::{collections::HashMap, ops::Range};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Min,
    Max,
}

impl DurationOp {
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
            Self::Mod => "%",
            Self::Pow => "^",
            Self::Min => "min_of",
            Self::Max => "max_of",
        }
    }
}

#[derive(Debug, Clone)]
pub enum DurationNode {
    Number {
        seconds: f64,
        duration: bool,
    },
    Step,
    Range,
    Unary {
        negative: bool,
        inner: Box<DurationExpr>,
    },
    Binary {
        op: DurationOp,
        left: Box<DurationExpr>,
        right: Box<DurationExpr>,
    },
}

#[derive(Debug, Clone)]
pub struct DurationExpr {
    pub node: DurationNode,
    pub wrapped: bool,
    span: Range<usize>,
}

const MAX_SECONDS: f64 = (1_u64 << 63) as f64 / 1e9;

impl DurationExpr {
    fn new(node: DurationNode, span: Range<usize>) -> Self {
        Self {
            node,
            wrapped: false,
            span,
        }
    }

    fn error(&self, message: &str) -> Error {
        Error {
            invalid_query: true,
            ..Error::new(format!("{}:{}: {message}", self.span.start, self.span.end))
        }
    }

    fn seconds(&self, step: f64, range: f64) -> Result<f64> {
        Ok(match &self.node {
            DurationNode::Number { seconds, .. } => *seconds,
            DurationNode::Step => step,
            DurationNode::Range => range,
            DurationNode::Unary { negative, inner } => {
                let value = inner.seconds(step, range)?;
                if *negative {
                    -value
                } else {
                    value
                }
            }
            DurationNode::Binary { op, left, right } => {
                let lhs = left.seconds(step, range)?;
                let rhs = right.seconds(step, range)?;
                match op {
                    DurationOp::Add => lhs + rhs,
                    DurationOp::Sub => lhs - rhs,
                    DurationOp::Mul => lhs * rhs,
                    DurationOp::Div if rhs == 0.0 => return Err(self.error("division by zero")),
                    DurationOp::Div => lhs / rhs,
                    DurationOp::Mod if rhs == 0.0 => return Err(self.error("modulo by zero")),
                    DurationOp::Mod => lhs % rhs,
                    DurationOp::Pow => lhs.powf(rhs),
                    DurationOp::Min | DurationOp::Max if lhs.is_nan() || rhs.is_nan() => f64::NAN,
                    DurationOp::Min => lhs.min(rhs),
                    DurationOp::Max => lhs.max(rhs),
                }
            }
        })
    }

    fn millis(&self, step: f64, range: f64, signed: bool) -> Result<i64> {
        let seconds = self.seconds(step, range)?;
        if !seconds.is_finite() {
            return Err(self.error("duration is NaN or infinite"));
        }
        if !signed && seconds <= 0.0 {
            return Err(self.error("duration must be greater than 0"));
        }
        if seconds.abs() > MAX_SECONDS {
            return Err(self.error("duration is out of range"));
        }
        Ok((seconds * 1000.0) as i64)
    }
}

impl Parser<'_> {
    pub(super) fn duration(&mut self) -> Result<(i64, Option<Box<DurationExpr>>)> {
        let expr = self.duration_expression(0)?;
        if let DurationNode::Number { seconds, .. } = expr.node {
            if seconds <= 0.0 {
                return Err(
                    Error::new("duration must be greater than 0").at(self.input, expr.span.start)
                );
            }
            Ok(((seconds * 1e9).round() as i64 / 1_000_000, None))
        } else {
            Ok((0, Some(Box::new(expr))))
        }
    }

    pub(super) fn offset_duration(&mut self) -> Result<(i64, i32, Option<Box<DurationExpr>>)> {
        // Without parentheses, arithmetic following an offset belongs to the outer query.
        let expr = self.duration_expression(4)?;
        if let DurationNode::Number { seconds, .. } = expr.node {
            let nanos = (seconds * 1e9).round() as i64;
            Ok((nanos / 1_000_000, (nanos % 1_000_000) as i32, None))
        } else {
            Ok((0, 0, Some(Box::new(expr))))
        }
    }

    fn duration_expression(&mut self, min_bp: u8) -> Result<DurationExpr> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return self.err("duration expression exceeds depth budget");
        }
        let mut left = self.duration_atom(min_bp)?;
        while !self.tokens[self.i].string {
            let (op, bp) = match self.peek() {
                "+" => (DurationOp::Add, 1),
                "-" => (DurationOp::Sub, 1),
                "*" => (DurationOp::Mul, 2),
                "/" => (DurationOp::Div, 2),
                "%" => (DurationOp::Mod, 2),
                "^" => (DurationOp::Pow, 3),
                _ => break,
            };
            if bp < min_bp {
                break;
            }
            self.charge_node()?;
            let position = self.take().pos;
            let right =
                self.duration_expression(if op == DurationOp::Pow { bp } else { bp + 1 })?;
            if matches!(right.node, DurationNode::Number { seconds: 0.0, .. }) {
                let error = match op {
                    DurationOp::Div => Some("division by zero"),
                    DurationOp::Mod => Some("modulo by zero"),
                    _ => None,
                };
                if let Some(error) = error {
                    return Err(Error::new(error).at(self.input, position));
                }
            }
            let span = left.span.start..right.span.end;
            left = DurationExpr::new(
                DurationNode::Binary {
                    op,
                    left: Box::new(left),
                    right: Box::new(right),
                },
                span,
            );
        }
        self.depth -= 1;
        Ok(left)
    }

    fn duration_atom(&mut self, min_bp: u8) -> Result<DurationExpr> {
        let start = self.pos();
        if self.eat("+") || self.eat("-") {
            self.charge_node()?;
            let negative = self.tokens[self.i - 1].text == "-";
            let mut expr = self.duration_expression(min_bp.max(3))?;
            if let DurationNode::Number { seconds, .. } = &mut expr.node {
                if negative {
                    *seconds = -*seconds;
                }
                expr.span.start = start;
            } else if negative || min_bp == 4 {
                let end = expr.span.end;
                expr = DurationExpr::new(
                    DurationNode::Unary {
                        negative,
                        inner: Box::new(expr),
                    },
                    start..end,
                );
            }
            return Ok(expr);
        }
        if self.eat("(") {
            let mut expr = self.duration_expression(0)?;
            self.expect(")")?;
            if matches!(expr.node, DurationNode::Number { .. }) {
                let span = start..self.tokens[self.i - 1].pos + 1;
                expr = DurationExpr::new(
                    DurationNode::Unary {
                        negative: false,
                        inner: Box::new(expr),
                    },
                    span,
                );
            }
            expr.wrapped = true;
            return Ok(expr);
        }
        let token = self.take();
        if token.string {
            return Err(Error::new("expected duration").at(self.input, start));
        }
        let name = token.text.to_ascii_lowercase();
        let node = match name.as_str() {
            "step" | "range" => {
                self.charge_node()?;
                self.expect("(")?;
                self.expect(")")?;
                if name == "step" {
                    DurationNode::Step
                } else {
                    DurationNode::Range
                }
            }
            "min_of" | "max_of" => {
                self.charge_node()?;
                self.expect("(")?;
                let left = Box::new(self.duration_expression(0)?);
                self.expect(",")?;
                let right = Box::new(self.duration_expression(0)?);
                self.expect(")")?;
                let op = if name == "min_of" {
                    DurationOp::Min
                } else {
                    DurationOp::Max
                };
                DurationNode::Binary { op, left, right }
            }
            _ => {
                let (seconds, duration) = match number(&token.text) {
                    Ok(n) => (n, false),
                    Err(_) => (
                        duration_ms(&token.text).map_err(|e| e.at(self.input, start))? as f64
                            / 1000.0,
                        true,
                    ),
                };
                if !seconds.is_finite() || seconds.abs() > MAX_SECONDS {
                    return Err(Error::new("duration out of range").at(self.input, start));
                }
                return Ok(DurationExpr::new(
                    DurationNode::Number { seconds, duration },
                    start..start + token.text.len(),
                ));
            }
        };
        Ok(DurationExpr::new(
            node,
            start..self.tokens[self.i - 1].pos + 1,
        ))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Durations {
    pub range: Option<i64>,
    pub step: Option<i64>,
    pub offset: i64,
}

/// Bind each dynamic selector once per query. Subqueries inherit the outer
/// step and range, even when they evaluate on a different grid.
#[derive(Default)]
pub(crate) struct BoundDurations(HashMap<usize, Durations>);

impl BoundDurations {
    pub fn new(expr: &Expr, start: i64, end: i64, step: i64) -> Result<Self> {
        let mut bindings = Self::default();
        let query_range = (i128::from(end) - i128::from(start)) as f64 / 1000.0;
        let query_step = step as f64 / 1000.0;
        expr.walk_checked(|expr| {
            let (timing, range, step) = match expr {
                Expr::Selector { timing, range, .. } => (timing, *range, None),
                Expr::Subquery {
                    timing,
                    range,
                    step,
                    ..
                } => (timing, Some(*range), *step),
                _ => return Ok(()),
            };
            if timing.range_expr.is_none()
                && timing.step_expr.is_none()
                && timing.offset_expr.is_none()
            {
                return Ok(());
            }
            let resolve = |expr: Option<&DurationExpr>, literal: Option<i64>, signed| match expr {
                Some(expr) => expr.millis(query_step, query_range, signed).map(Some),
                None => Ok(literal),
            };
            let values = Durations {
                offset: resolve(timing.offset_expr.as_deref(), Some(timing.offset), true)?.unwrap(),
                step: resolve(timing.step_expr.as_deref(), step, false)?,
                range: resolve(timing.range_expr.as_deref(), range, false)?,
            };
            bindings
                .0
                .insert(std::ptr::from_ref(timing) as usize, values);
            Ok(())
        })?;
        Ok(bindings)
    }

    pub fn get(&self, timing: &Timing, range: Option<i64>, step: Option<i64>) -> Durations {
        self.0
            .get(&(std::ptr::from_ref(timing) as usize))
            .copied()
            .unwrap_or(Durations {
                range,
                step,
                offset: timing.offset,
            })
    }
}

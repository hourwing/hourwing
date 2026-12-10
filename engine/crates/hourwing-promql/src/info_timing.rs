//! Shared reference time for selecting and evaluating an info call's metadata.

use crate::parser::{At, BoundDurations, Expr, Timing, Type};
use crate::{Error, Result};

const NANOS_PER_MILLI: i128 = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InfoReference {
    Offset(i128),
    Fixed(i128),
}

impl InfoReference {
    pub(crate) fn at(&self, t: i64) -> Result<i64> {
        let time = match *self {
            Self::Offset(offset) => i128::from(t) - offset,
            Self::Fixed(time) => time,
        };
        i64::try_from(time).map_err(|_| Error::new("timestamp overflow"))
    }
}

/// Pass the first argument of info and the original query bounds. The resulting
/// reference is relative to the caller's evaluation step unless it has an anchor.
pub(crate) fn reference(
    expr: &Expr,
    durations: &BoundDurations,
    query_start: i64,
    query_end: i64,
) -> Result<InfoReference> {
    let mut walk = ReferenceWalk {
        durations,
        query_start,
        query_end,
        first: None,
        uniform: true,
    };
    walk.visit(expr, SubqueryTiming::default())?;
    Ok(if walk.uniform {
        walk.first.unwrap_or(InfoReference::Offset(0))
    } else {
        InfoReference::Offset(0)
    })
}

#[derive(Clone, Copy, Default)]
struct SubqueryTiming {
    anchor: Option<i64>,
    offset_nanos: i128,
}

struct ReferenceWalk<'a> {
    durations: &'a BoundDurations,
    query_start: i64,
    query_end: i64,
    first: Option<InfoReference>,
    uniform: bool,
}

impl ReferenceWalk<'_> {
    fn with_timing(
        &self,
        enclosing: SubqueryTiming,
        timing: &Timing,
        offset: i64,
    ) -> SubqueryTiming {
        let offset_nanos =
            i128::from(offset) * NANOS_PER_MILLI + i128::from(timing.offset_submillis_nanos);
        let anchor = match timing.at {
            Some(At::Timestamp(t)) => Some(t),
            Some(At::Start) => Some(self.query_start),
            Some(At::End) => Some(self.query_end),
            None => None,
        };
        if anchor.is_some() {
            // A nearer @ discards all enclosing anchors and offsets.
            SubqueryTiming {
                anchor,
                offset_nanos,
            }
        } else {
            SubqueryTiming {
                anchor: enclosing.anchor,
                offset_nanos: enclosing.offset_nanos + offset_nanos,
            }
        }
    }

    fn visit(&mut self, expr: &Expr, enclosing: SubqueryTiming) -> Result<bool> {
        if !matches!(expr.type_of(), Type::Vector | Type::Matrix) {
            return Ok(false);
        }
        let has_selector = match expr {
            Expr::Selector { range, timing, .. } => {
                let offset = self.durations.get(timing, *range, None).offset;
                let timing = self.with_timing(enclosing, timing, offset);
                // As in Prometheus, truncate after summing the whole offset path.
                let offset = timing.offset_nanos / NANOS_PER_MILLI;
                let reference = match timing.anchor {
                    Some(t) => InfoReference::Fixed(i128::from(t) - offset),
                    None => InfoReference::Offset(offset),
                };
                self.uniform &= *self.first.get_or_insert(reference) == reference;
                return Ok(true);
            }
            Expr::Subquery {
                expr,
                range,
                step,
                timing,
            } => {
                let offset = self.durations.get(timing, Some(*range), *step).offset;
                self.visit(expr, self.with_timing(enclosing, timing, offset))?
            }
            Expr::Paren(expr) | Expr::Unary { expr, .. } => self.visit(expr, enclosing)?,
            Expr::Binary { lhs, rhs, .. } => {
                let left = self.visit(lhs, enclosing)?;
                let right = self.visit(rhs, enclosing)?;
                left || right
            }
            Expr::Aggregate { expr, param, .. } => {
                let mut has_selector = self.visit(expr, enclosing)?;
                if let Some(param) = param {
                    has_selector |= self.visit(param, enclosing)?;
                }
                has_selector
            }
            Expr::Call { name, args } if name == "info" => {
                // The matcher argument supplies labels and contributes no vector path.
                let data = args
                    .first()
                    .ok_or_else(|| Error::new("info requires an instant vector argument"))?;
                return self.visit(data, enclosing);
            }
            Expr::Call { args, .. } => {
                let mut has_selector = false;
                for arg in args {
                    has_selector |= self.visit(arg, enclosing)?;
                }
                has_selector
            }
            Expr::Number(_) | Expr::String(_) => false,
        };
        // A selector-free vector-producing path forces evaluation-time lookup.
        self.uniform &= has_selector;
        Ok(has_selector)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse;

    const START: i64 = 100_005;
    const END: i64 = 130_012;
    const STEP: i64 = 10_000;

    fn bind(expr: &Expr) -> Result<InfoReference> {
        let durations = BoundDurations::new(expr, START, END, STEP)?;
        reference(expr, &durations, START, END)
    }

    fn check(cases: &[(&str, i64, i64)]) {
        for &(query, first, second) in cases {
            let expr = parse(query).unwrap_or_else(|err| panic!("{query}: {err}"));
            let reference = bind(&expr).unwrap_or_else(|err| panic!("{query}: {err}"));
            assert_eq!(reference.at(210_000).unwrap(), first, "{query}");
            assert_eq!(reference.at(220_000).unwrap(), second, "{query}");
        }
    }

    #[test]
    fn compares_effective_fixed_and_relative_references() {
        check(&[
            ("a offset 2s or b offset 2s", 208_000, 218_000),
            ("a offset -2s", 212_000, 222_000),
            ("a offset 2s or b offset -2s", 210_000, 220_000),
            (
                "a @ 10 offset 2s or b @ 6 offset -2s or c @ 8",
                8_000,
                8_000,
            ),
            ("a @ 10 offset -2s", 12_000, 12_000),
            ("a @ 10 offset 2s", 8_000, 8_000),
            ("a @ -10 offset -2s", -8_000, -8_000),
            ("a @ 10 or b @ 12", 210_000, 220_000),
            ("a @ 208 or b offset 2s", 210_000, 220_000),
            ("a @ start()", START, START),
            ("a @ end() offset 1s", END - 1_000, END - 1_000),
        ]);
    }

    #[test]
    fn follows_only_vector_and_matrix_producing_paths() {
        check(&[
            ("vector(1)", 210_000, 220_000),
            ("a @ 8 or vector(1)", 210_000, 220_000),
            ("vector(1) or a @ 8", 210_000, 220_000),
            ("a offset 2s or vector(1)", 210_000, 220_000),
            ("vector(scalar(a @ 8))", 210_000, 220_000),
            ("scalar(a @ 12) * -(b @ 8)", 8_000, 8_000),
            ("topk(scalar(a @ 12), b @ 8)", 8_000, 8_000),
            ("last_over_time(a[1m] @ 8)", 8_000, 8_000),
            (r#"info(a @ 8, {data=~".*"} @ 12 offset -1s)"#, 8_000, 8_000),
            (
                r#"info(vector(1), {data=~".*"} @ 12) or a @ 8"#,
                210_000,
                220_000,
            ),
        ]);
    }

    #[test]
    fn subquery_offsets_accumulate_through_the_nearest_anchor() {
        check(&[
            (
                "last_over_time(a offset 2s[1m:7s] offset -3s)",
                211_000,
                221_000,
            ),
            (
                "last_over_time(last_over_time(a offset 2s[1m:7s] offset 3s)[2m:15s] offset 4s)",
                201_000,
                211_000,
            ),
            (
                "last_over_time(last_over_time(a offset 2s[1m:7s] offset 3s @ 21)[2m:15s] @ 95 offset 4s)",
                16_000,
                16_000,
            ),
            (
                "last_over_time(a offset 2s[1m:7s] @ end() offset 3s)",
                END - 5_000,
                END - 5_000,
            ),
            (
                "last_over_time(a @ 21 offset 2s[1m:7s] @ 95 offset 3s)",
                19_000,
                19_000,
            ),
            (
                "last_over_time(vector(1)[1m:7s] @ 95) or a @ 21",
                210_000,
                220_000,
            ),
            (
                "last_over_time(a offset step()[1m:7s] offset (2 * step()))",
                180_000,
                190_000,
            ),
            (
                "last_over_time(a offset -step()[1m:7s] @ end() offset range())",
                START + STEP,
                START + STEP,
            ),
            (
                "last_over_time(a offset 0.0006[1s:1s] offset 0.0006) or b offset 1ms",
                209_999,
                219_999,
            ),
            (
                "last_over_time(a offset -0.0006[1s:1s] @ 1 offset -0.0006) or b @ 1.001",
                1_001,
                1_001,
            ),
        ]);
    }

    #[test]
    fn timestamp_overflow_is_reported_at_lookup() {
        let relative = bind(&parse("a offset 1ms").unwrap()).unwrap();
        assert_eq!(
            relative.at(i64::MIN).unwrap_err().message,
            "timestamp overflow"
        );
        let expr = parse("a @ end() offset -1ms").unwrap();
        let durations = BoundDurations::new(&expr, i64::MAX, i64::MAX, 0).unwrap();
        let fixed = reference(&expr, &durations, i64::MAX, i64::MAX).unwrap();
        assert_eq!(fixed.at(0).unwrap_err().message, "timestamp overflow");
    }
}

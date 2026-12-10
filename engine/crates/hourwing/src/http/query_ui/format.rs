//! PromQL's canonical spacing and 100-byte pretty-print rule.

use super::ast::{match_op, number};
use hourwing_promql::parser::{
    is_prometheus_printable, At, DurationExpr, DurationNode, DurationOp, Expr, Matching,
    RangeModifier, Timing,
};
use hourwing_promql::{MatchOp, Matcher};
use std::fmt::Write;

fn quoted(value: &str) -> String {
    escape_unprintable(hourwing_promql::parser::quote_string(value.as_bytes()))
}

fn escape_unprintable(quoted: String) -> String {
    // Retain the ASCII escapes already produced by the parser, including
    // byte escapes for string literals that contain invalid UTF-8.
    let needs_escape = |c: char| !c.is_ascii() && !is_prometheus_printable(c);
    let Some(first) = quoted.find(needs_escape) else {
        return quoted;
    };
    let mut out = String::with_capacity(quoted.len());
    out.push_str(&quoted[..first]);
    for c in quoted[first..].chars() {
        if needs_escape(c) {
            let rune = u32::from(c);
            if rune <= 0xffff {
                write!(out, "\\u{rune:04x}").unwrap();
            } else {
                write!(out, "\\U{rune:08x}").unwrap();
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn label(name: &str) -> String {
    if hourwing_promql::parser::valid_unquoted_label(name) {
        name.to_owned()
    } else {
        quoted(name)
    }
}

fn labels(names: &[String]) -> String {
    names
        .iter()
        .map(|s| label(s))
        .collect::<Vec<_>>()
        .join(", ")
}

fn duration(ms: i64) -> String {
    let mut rest = ms.unsigned_abs();
    if rest == 0 {
        return "0s".into();
    }
    let mut out = if ms < 0 {
        "-".to_owned()
    } else {
        String::new()
    };
    for (unit, suffix) in [
        (31_536_000_000, "y"),
        (604_800_000, "w"),
        (86_400_000, "d"),
        (3_600_000, "h"),
        (60_000, "m"),
        (1000, "s"),
        (1, "ms"),
    ] {
        // Prometheus only uses years and weeks for exact multiples.
        if rest >= unit && (unit <= 86_400_000 || rest % unit == 0) {
            write!(out, "{}{suffix}", rest / unit).unwrap();
            rest %= unit;
        }
    }
    out
}

fn duration_expr(expr: &DurationExpr) -> String {
    let value = match &expr.node {
        DurationNode::Number {
            seconds,
            duration: true,
        } => duration((seconds * 1000.0).round() as i64),
        DurationNode::Number {
            seconds,
            duration: false,
        } => number(*seconds),
        DurationNode::Step => "step()".into(),
        DurationNode::Range => "range()".into(),
        DurationNode::Unary { negative, inner } => format!(
            "{}{}",
            if *negative { "-" } else { "" },
            duration_expr(inner)
        ),
        DurationNode::Binary { op, left, right } => {
            let (left, right) = (duration_expr(left), duration_expr(right));
            if matches!(op, DurationOp::Min | DurationOp::Max) {
                format!("{}({left}, {right})", op.symbol())
            } else {
                format!("{left} {} {right}", op.symbol())
            }
        }
    };
    if expr.wrapped {
        format!("({value})")
    } else {
        value
    }
}

fn timing(out: &mut String, t: &Timing, matrix_selector: bool) {
    let modifier = match t.range_modifier {
        Some(RangeModifier::Anchored) => " anchored",
        Some(RangeModifier::Smoothed) => " smoothed",
        None => "",
    };
    if matrix_selector {
        out.push_str(modifier);
    }
    match t.at {
        Some(At::Start) => out.push_str(" @ start()"),
        Some(At::End) => out.push_str(" @ end()"),
        Some(At::Timestamp(ms)) => write!(out, " @ {:.3}", ms as f64 / 1000.0).unwrap(),
        None => {}
    }
    if !matrix_selector {
        out.push_str(modifier);
    }
    if let Some(expr) = &t.offset_expr {
        write!(out, " offset {}", duration_expr(expr)).unwrap();
    } else if t.offset != 0 {
        write!(out, " offset {}", duration(t.offset)).unwrap();
    }
}

fn selector(name: Option<&str>, matchers: &[Matcher], range: Option<i64>, t: &Timing) -> String {
    let mut out = name.unwrap_or_default().to_owned();
    let mut ms: Vec<_> = matchers
        .iter()
        .filter(|m| {
            !(m.name == "__name__" && m.op == MatchOp::Eq && name == Some(m.value.as_str()))
        })
        .map(|m| format!("{}{}{}", label(&m.name), match_op(m.op), quoted(&m.value)))
        .collect();
    if !ms.is_empty() {
        ms.sort_unstable();
        write!(out, "{{{}}}", ms.join(",")).unwrap();
    }
    if let Some(ms) = range {
        write!(
            out,
            "[{}]",
            t.range_expr
                .as_deref()
                .map_or_else(|| duration(ms), duration_expr)
        )
        .unwrap();
    }
    timing(&mut out, t, range.is_some());
    out
}

fn binary_op(op: &str, m: &Matching) -> String {
    let mut out = op.to_owned();
    if m.bool_ {
        out.push_str(" bool");
    }
    let names = m.labels.as_deref().unwrap_or_default();
    if m.on || !names.is_empty() || m.group.is_some() {
        let mode = if m.on { "on" } else { "ignoring" };
        write!(out, " {mode} ({})", labels(names)).unwrap();
    }
    if let Some(left) = m.group {
        let side = if left { "left" } else { "right" };
        write!(out, " group_{side} ({})", labels(&m.include)).unwrap();
    }
    match (m.fill_left, m.fill_right) {
        (Some(left), Some(right)) if left == right => {
            write!(out, " fill ({})", fill_number(left)).unwrap();
        }
        (left, right) => {
            if let Some(value) = left {
                write!(out, " fill_left ({})", fill_number(value)).unwrap();
            }
            if let Some(value) = right {
                write!(out, " fill_right ({})", fill_number(value)).unwrap();
            }
        }
    }
    out
}

fn fill_number(value: f64) -> String {
    let fixed = hourwing_promql::aggregate::format_float(value);
    let magnitude = value.abs();
    // Go's default float format switches to exponent notation outside this range.
    if !value.is_finite() || value == 0.0 || (1e-4..1e6).contains(&magnitude) {
        return fixed;
    }
    let (sign, unsigned) = fixed
        .strip_prefix('-')
        .map_or(("", fixed.as_str()), |n| ("-", n));
    let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let (exponent, digits) = if let Some(fraction) = unsigned.strip_prefix("0.") {
        let digits = fraction.trim_start_matches('0');
        (
            digits.len() as i32 - fraction.len() as i32 - 1,
            digits.to_owned(),
        )
    } else {
        (integer.len() as i32 - 1, format!("{integer}{fraction}"))
    };
    let (first, rest) = digits.trim_end_matches('0').split_at(1);
    if rest.is_empty() {
        format!("{sign}{first}e{exponent:+03}")
    } else {
        format!("{sign}{first}.{rest}e{exponent:+03}")
    }
}

/// Aggregates, calls and parentheses share the same line-breaking rules.
enum Part {
    Atom(String),
    Call(String, Vec<Part>),
    Binary(Box<Part>, String, Box<Part>),
    Prefix(&'static str, Box<Part>),
    Suffix(Box<Part>, String),
}

impl Part {
    fn from_expr(expr: &Expr) -> Self {
        match expr {
            Expr::Number(n) => Self::Atom(number(*n)),
            Expr::String(s) => Self::Atom(escape_unprintable(s.quoted())),
            Expr::Selector {
                name,
                matchers,
                range,
                timing: t,
            } => Self::Atom(selector(name.as_deref(), matchers, *range, t)),
            Expr::Subquery {
                expr,
                range,
                step,
                timing: t,
            } => {
                let mut suffix = format!(
                    "[{}:{}]",
                    t.range_expr
                        .as_deref()
                        .map_or_else(|| duration(*range), duration_expr),
                    t.step_expr
                        .as_deref()
                        .map_or_else(|| step.map(duration).unwrap_or_default(), duration_expr)
                );
                timing(&mut suffix, t, false);
                Self::Suffix(Box::new(Self::from_expr(expr)), suffix)
            }
            Expr::Paren(e) => Self::Call(String::new(), vec![Self::from_expr(e)]),
            Expr::Unary { negative, expr } => Self::Prefix(
                if *negative { "-" } else { "+" },
                Box::new(Self::from_expr(expr)),
            ),
            Expr::Binary {
                op,
                matching,
                lhs,
                rhs,
            } => Self::Binary(
                Box::new(Self::from_expr(lhs)),
                binary_op(op, matching),
                Box::new(Self::from_expr(rhs)),
            ),
            Expr::Aggregate {
                op,
                grouping,
                param,
                expr,
            } => {
                let mut name = op.clone();
                if grouping.without || !grouping.labels.is_empty() {
                    let mode = if grouping.without { "without" } else { "by" };
                    write!(name, " {mode} ({}) ", labels(&grouping.labels)).unwrap();
                }
                Self::Call(
                    name,
                    param
                        .iter()
                        .map(|p| Self::from_expr(p))
                        .chain(std::iter::once(Self::from_expr(expr)))
                        .collect(),
                )
            }
            Expr::Call { name, args } => {
                Self::Call(name.clone(), args.iter().map(Self::from_expr).collect())
            }
        }
    }

    fn render(&self, out: &mut String, level: usize, pretty: bool) {
        let prefix = out.len();
        if pretty && level > 0 {
            out.push_str(&"  ".repeat(level));
        }
        let start = out.len();
        match self {
            Self::Atom(value) => out.push_str(value),
            Self::Prefix(sign, child) => {
                out.push_str(sign);
                if pretty {
                    let mut value = String::new();
                    child.render(&mut value, level, true);
                    out.push_str(value.trim_start());
                } else {
                    child.render(out, 0, false);
                }
            }
            Self::Call(name, args) => {
                out.push_str(name);
                out.push('(');
                for (i, arg) in args.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    arg.render(out, 0, false);
                }
                out.push(')');
                if pretty && out.len() - start > 100 {
                    out.truncate(start);
                    writeln!(out, "{name}(").unwrap();
                    for (i, arg) in args.iter().enumerate() {
                        if i > 0 {
                            out.push_str(",\n");
                        }
                        arg.render(out, level + 1, true);
                    }
                    write!(out, "\n{})", "  ".repeat(level)).unwrap();
                }
            }
            Self::Binary(lhs, op, rhs) => {
                lhs.render(out, 0, false);
                write!(out, " {op} ").unwrap();
                rhs.render(out, 0, false);
                if pretty && out.len() - start > 100 {
                    out.truncate(prefix);
                    lhs.render(out, level + 1, true);
                    write!(out, "\n{}{op}\n", "  ".repeat(level)).unwrap();
                    rhs.render(out, level + 1, true);
                }
            }
            Self::Suffix(child, suffix) => {
                child.render(out, 0, false);
                if pretty {
                    if out.len() - start + suffix.len() > 100 {
                        out.truncate(prefix);
                        child.render(out, level, true);
                    } else {
                        // Upstream prints an unsplit subquery without indentation.
                        out.replace_range(prefix..start, "");
                    }
                }
                out.push_str(suffix);
            }
        }
    }
}

pub(super) fn pretty(expr: &Expr) -> String {
    let mut out = String::new();
    Part::from_expr(expr).render(&mut out, 0, true);
    out
}

#[cfg(test)]
mod quote_tests {
    use super::{super::ast, pretty};
    use hourwing_promql::parser::parse;

    #[test]
    fn quoted_names_and_strings_use_prometheus_escape_sequences() {
        // Cover raw input as well as escaped source literals, since the latter
        // become the same Unicode characters in the parsed tree.
        let raw_matcher = "m{\"a\u{200d}\"=\"x\u{e000}\u{10ffff}\"}";
        let printable = "m{\"o\u{0308}\"=\"\u{16ea0}\u{1e6e3}\u{1faea}\"}";
        for (source, want) in [
            (raw_matcher, r#"m{"a\u200d"="x\ue000\U0010ffff"}"#),
            (r#"{"\ue000"}"#, r#"{__name__="\ue000"}"#),
            (
                r#"sum by ("\u200d", "\ue000", "\U0010ffff") (m)"#,
                r#"sum by ("\u200d", "\ue000", "\U0010ffff") (m)"#,
            ),
            (
                r#"a + on ("\u200d") group_left ("\U0010ffff") b"#,
                r#"a + on ("\u200d") group_left ("\U0010ffff") b"#,
            ),
            (r#""a\x80\u200d""#, r#""a\x80\u200d""#),
            (
                r#""\t\x1f\u007f\u0085\u00a0\u00ad\u2028""#,
                r#""\t\x1f\x7f\u0085\u00a0\u00ad\u2028""#,
            ),
            (printable, printable),
        ] {
            let expr = parse(source).unwrap();
            assert_eq!(pretty(&expr), want, "{source:?}");
            let round_tripped = parse(want).unwrap();
            assert_eq!(
                ast::describe(&round_tripped),
                ast::describe(&expr),
                "{source:?}"
            );
        }
    }
}

#[cfg(test)]
mod fill_tests {
    use super::{super::ast, pretty};
    use hourwing_promql::parser::parse;
    use serde_json::json;

    #[test]
    fn fill_format_canonicalizes_order_numbers_and_equal_values() {
        for (query, expected) in [
            (
                "a > bool on(job) group_right(region) fill_right(1e-7) fill_left(-2m3ms) b",
                "a > bool on (job) group_right (region) fill_left (-120.003) fill_right (1e-07) b",
            ),
            (
                "a + fill_right(1000000) fill_left(1e6) b",
                "a + fill (1e+06) b",
            ),
            ("a + fill(NaN) b", "a + fill_left (NaN) fill_right (NaN) b"),
            ("a + fill(Inf) b", "a + fill (+Inf) b"),
            ("a + fill(-0) b", "a + fill (-0) b"),
        ] {
            assert_eq!(pretty(&parse(query).unwrap()), expected);
            assert!(parse(expected).is_ok(), "{expected}");
        }
    }

    #[test]
    fn fill_ast_uses_numeric_values_and_reports_nested_nonfinite_values() {
        let expr = parse("a + fill_right(-2.5) b").unwrap();
        assert_eq!(
            ast::describe(&expr)["matching"]["fillValues"],
            json!({"lhs": null, "rhs": -2.5})
        );
        assert_eq!(ast::nonfinite_fill(&expr), None);
        let expr = parse("sum(a + fill_left(-Inf) b) + fill(NaN) c").unwrap();
        assert_eq!(ast::nonfinite_fill(&expr), Some(f64::NEG_INFINITY));
    }
}

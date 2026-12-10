//! Prometheus v3 query-tree wire format for the same AST used by the evaluator.

use hourwing_promql::parser::{
    At, DurationExpr, DurationNode, Expr, Matching, RangeModifier, Timing, Type,
};
use hourwing_promql::{MatchOp, Matcher};
use serde_json::{json, Value};

pub(super) fn number(value: f64) -> String {
    match value {
        f64::INFINITY => "+Inf".into(),
        f64::NEG_INFINITY => "-Inf".into(),
        other => other.to_string(),
    }
}

pub(super) fn match_op(op: MatchOp) -> &'static str {
    match op {
        MatchOp::Eq => "=",
        MatchOp::Ne => "!=",
        MatchOp::Re => "=~",
        MatchOp::Nre => "!~",
    }
}

fn type_name(ty: Type) -> &'static str {
    match ty {
        Type::Vector => "vector",
        Type::Scalar => "scalar",
        Type::Matrix => "matrix",
        Type::String => "string",
    }
}

fn timing(node: &mut Value, t: &Timing) {
    let (timestamp, start_or_end) = match t.at {
        Some(At::Timestamp(ms)) => (Some(ms), None),
        Some(At::Start) => (None, Some("start")),
        Some(At::End) => (None, Some("end")),
        None => (None, None),
    };
    node["offset"] = json!(t.offset);
    node["offsetExpr"] = duration_expr(t.offset_expr.as_deref());
    node["timestamp"] = json!(timestamp);
    node["startOrEnd"] = json!(start_or_end);
}

fn duration_expr(expr: Option<&DurationExpr>) -> Value {
    let Some(expr) = expr else { return Value::Null };
    let (op, left, right) = match &expr.node {
        DurationNode::Number { seconds, duration } => {
            return json!({"type":"numberLiteral", "val":number(*seconds), "duration":duration})
        }
        DurationNode::Step => ("step", None, None),
        DurationNode::Range => ("range", None, None),
        DurationNode::Unary { negative, inner } => (
            if *negative { "-" } else { "+" },
            None,
            Some(inner.as_ref()),
        ),
        DurationNode::Binary { op, left, right } => {
            (op.symbol(), Some(left.as_ref()), Some(right.as_ref()))
        }
    };
    json!({"type":"durationExpr", "op":op, "lhs":duration_expr(left), "rhs":duration_expr(right), "wrapped":expr.wrapped})
}

fn selector(name: Option<&str>, matchers: &[Matcher], range: Option<i64>, t: &Timing) -> Value {
    let implicit = matchers.iter().position(|m| {
        m.name == "__name__" && m.op == MatchOp::Eq && name == Some(m.value.as_str())
    });
    // Prometheus appends the metric-prefix matcher after the explicit matchers.
    let ordered = (0..matchers.len())
        .filter(|i| Some(*i) != implicit)
        .chain(implicit);
    let labels: Vec<_> = ordered
        .map(|i| {
            let m = &matchers[i];
            json!({"name":m.name, "value":m.value, "type":match_op(m.op)})
        })
        .collect();
    let mut node = json!({
        "type":"vectorSelector", "name":name.unwrap_or_default(), "matchers":labels,
        "anchored":t.range_modifier == Some(RangeModifier::Anchored),
        "smoothed":t.range_modifier == Some(RangeModifier::Smoothed)
    });
    timing(&mut node, t);
    if let Some(ms) = range {
        node["type"] = json!("matrixSelector");
        node["range"] = json!(ms);
        node["rangeExpr"] = duration_expr(t.range_expr.as_deref());
    }
    node
}

fn vector_matching(op: &str, m: &Matching) -> Value {
    let card = match (op, m.group) {
        ("and" | "or" | "unless", _) => "many-to-many",
        (_, Some(true)) => "many-to-one",
        (_, Some(false)) => "one-to-many",
        _ => "one-to-one",
    };
    json!({"card":card, "labels":m.labels.as_deref().unwrap_or_default(), "on":m.on,
           "include":m.include, "fillValues":{"lhs":m.fill_left, "rhs":m.fill_right}})
}

pub(super) fn nonfinite_fill(expr: &Expr) -> Option<f64> {
    // The upstream encoder rejects non-finite fill numbers. Walk the tree in a
    // stable order so the error is repeatable when several values are non-finite.
    match expr {
        Expr::Binary {
            lhs, matching, rhs, ..
        } => nonfinite_fill(lhs)
            .or_else(|| matching.fill_left.filter(|value| !value.is_finite()))
            .or_else(|| matching.fill_right.filter(|value| !value.is_finite()))
            .or_else(|| nonfinite_fill(rhs)),
        Expr::Paren(expr) | Expr::Unary { expr, .. } | Expr::Subquery { expr, .. } => {
            nonfinite_fill(expr)
        }
        Expr::Aggregate { param, expr, .. } => {
            nonfinite_fill(expr).or_else(|| param.as_deref().and_then(nonfinite_fill))
        }
        Expr::Call { args, .. } => args.iter().find_map(nonfinite_fill),
        Expr::Selector { .. } | Expr::Number(_) | Expr::String(_) => None,
    }
}

fn function(name: &str) -> Value {
    let signature = hourwing_promql::functions::signature(name).expect("validated function");
    let arg_types: Vec<_> = signature.args.iter().copied().map(type_name).collect();
    json!({"name":name, "argTypes":arg_types, "variadic":signature.variadic, "returnType":type_name(signature.result)})
}

pub(super) fn describe(expr: &Expr) -> Value {
    match expr {
        Expr::Number(n) => json!({"type":"numberLiteral", "val":number(*n)}),
        Expr::String(s) => json!({"type":"stringLiteral", "val":s.to_string_lossy()}),
        Expr::Paren(child) => json!({"type":"parenExpr", "expr":describe(child)}),
        Expr::Unary { negative, expr } => json!({
            "type":"unaryExpr", "op":if *negative { "-" } else { "+" }, "expr":describe(expr)
        }),
        Expr::Selector {
            name,
            matchers,
            range,
            timing,
        } => selector(name.as_deref(), matchers, *range, timing),
        Expr::Subquery {
            expr,
            range,
            step,
            timing: t,
        } => {
            let mut node = json!({"type":"subquery", "expr":describe(expr), "range":range,
                                 "step":step.unwrap_or(0), "stepExpr":duration_expr(t.step_expr.as_deref()),
                                 "rangeExpr":duration_expr(t.range_expr.as_deref())});
            timing(&mut node, t);
            node
        }
        Expr::Binary {
            op,
            lhs,
            rhs,
            matching,
        } => {
            let vm = if lhs.type_of() == Type::Vector && rhs.type_of() == Type::Vector {
                vector_matching(op, matching)
            } else {
                Value::Null
            };
            json!({"type":"binaryExpr", "op":op, "lhs":describe(lhs), "rhs":describe(rhs),
                   "matching":vm, "bool":matching.bool_})
        }
        Expr::Aggregate {
            op,
            grouping,
            expr,
            param,
        } => json!({
            "type":"aggregation", "op":op, "expr":describe(expr), "param":param.as_deref().map(describe),
            "grouping":grouping.labels, "without":grouping.without
        }),
        Expr::Call { name, args } => json!({
            "type":"call", "func":function(name),
            "args":args.iter().map(describe).collect::<Vec<_>>()
        }),
    }
}

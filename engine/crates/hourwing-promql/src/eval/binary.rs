//! Binary sample dispatch and instant-vector matching.
use crate::annotations::AnnotationSink;
use crate::histogram;
use crate::parser::{is_trim, Matching};
use crate::{
    drop_name, sample_weight, set_label, unique, Error, InstantSample, Labels, Result, SampleValue,
    Value,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn signature(labels: &Labels, m: &Matching) -> Labels {
    labels.project(m.labels.as_deref().unwrap_or_default(), !m.on)
}
fn comparison(op: &str) -> bool {
    matches!(op, "==" | "!=" | "<" | ">" | "<=" | ">=")
}
fn operation(op: &str, a: f64, b: f64) -> (f64, bool) {
    match op {
        "+" => (a + b, true),
        "-" => (a - b, true),
        "*" => (a * b, true),
        "/" => (a / b, true),
        "%" => (crate::math::modulo(a, b), true),
        "^" => (crate::math::pow(a, b), true),
        "atan2" => (a.atan2(b), true),
        "==" => (a, a == b),
        "!=" => (a, a != b),
        "<" => (a, a < b),
        ">" => (a, a > b),
        "<=" => (a, a <= b),
        ">=" => (a, a >= b),
        _ => unreachable!(),
    }
}
fn changes_metric_schema(op: &str) -> bool {
    matches!(op, "+" | "-" | "*" | "/" | "%" | "^" | "atan2")
}

struct BinaryEval<'a, 'b> {
    annotations: &'a mut AnnotationSink<'b>,
    histogram_budget: &'a mut usize,
    keep_last_annotation: bool,
    last_annotation: Option<BinaryAnnotation>,
}

enum BinaryAnnotation {
    Incompatible(&'static str, &'static str),
    BucketLayout,
    ResetCollision(&'static str),
    Reconciled(&'static str),
}

impl BinaryAnnotation {
    fn record(self, op: &str, sink: &mut AnnotationSink<'_>) {
        match self {
            Self::Incompatible(lhs, rhs) => sink.info(format_args!(
                "incompatible sample types encountered for binary operator {op:?}: {lhs} {op} {rhs}"
            )),
            Self::BucketLayout => sink.warning(format_args!(
                "incompatible bucket layout encountered for binary operator {op}"
            )),
            Self::ResetCollision(operation) => sink.reset_collision(operation),
            Self::Reconciled(operation) => sink.reconciled(operation),
        }
    }
}

impl BinaryEval<'_, '_> {
    fn charge_histogram(&mut self, weight: usize) -> Result<()> {
        *self.histogram_budget = self
            .histogram_budget
            .checked_sub(weight)
            .ok_or_else(|| Error::new("query sample budget exceeded"))?;
        Ok(())
    }

    fn annotate(&mut self, op: &str, annotation: BinaryAnnotation) {
        if self.keep_last_annotation {
            // Upstream merges one binary operation's last annotation at each step.
            self.last_annotation = Some(annotation);
        } else {
            annotation.record(op, self.annotations);
        }
    }
}

fn sample_operation(
    op: &str,
    left: &SampleValue,
    right: &SampleValue,
    eval: &mut BinaryEval<'_, '_>,
) -> Result<Option<(SampleValue, bool)>> {
    let result = match (left, right) {
        (SampleValue::Float(a), SampleValue::Float(b)) if !is_trim(op) => {
            let (value, keep) = operation(op, *a, *b);
            Some((SampleValue::Float(value), keep))
        }
        (SampleValue::Histogram(a), SampleValue::Histogram(b)) => match op {
            "+" | "-" => {
                if a.uses_custom_buckets() != b.uses_custom_buckets() {
                    eval.annotate(op, BinaryAnnotation::BucketLayout);
                    return Ok(None);
                }
                let operation = if op == "-" { "subtraction" } else { "addition" };
                if histogram::reset_collision(a, b) {
                    eval.annotate(op, BinaryAnnotation::ResetCollision(operation));
                    if eval.keep_last_annotation {
                        return Ok(None);
                    }
                }
                if a.custom_values != b.custom_values {
                    eval.annotate(op, BinaryAnnotation::Reconciled(operation));
                }
                eval.charge_histogram(sample_weight(left) + sample_weight(right))?;
                let hist =
                    histogram::combine(a, b, op == "-").ok_or_else(histogram::layout_error)?;
                Some((SampleValue::Histogram(Arc::new(hist)), true))
            }
            "==" => Some((SampleValue::Histogram(a.clone()), histogram::equal(a, b))),
            "!=" => Some((SampleValue::Histogram(a.clone()), !histogram::equal(a, b))),
            _ => None,
        },
        (SampleValue::Histogram(hist), SampleValue::Float(cutoff)) if is_trim(op) => {
            eval.charge_histogram(sample_weight(left))?;
            let value = histogram::trimmed(hist, *cutoff, op == "</")
                .ok_or_else(histogram::layout_error)?;
            Some((SampleValue::Histogram(value), true))
        }
        (SampleValue::Histogram(hist), SampleValue::Float(scalar)) if matches!(op, "*" | "/") => {
            eval.charge_histogram(sample_weight(left))?;
            let value =
                histogram::scaled(hist, *scalar, op == "/").ok_or_else(histogram::layout_error)?;
            Some((SampleValue::Histogram(Arc::new(value)), true))
        }
        (SampleValue::Float(scalar), SampleValue::Histogram(hist)) if op == "*" => {
            eval.charge_histogram(sample_weight(right))?;
            let value =
                histogram::scaled(hist, *scalar, false).ok_or_else(histogram::layout_error)?;
            Some((SampleValue::Histogram(Arc::new(value)), true))
        }
        _ => None,
    };
    if result.is_none() {
        let sample_type = |value: &SampleValue| match value {
            SampleValue::Float(_) => "float",
            SampleValue::Histogram(_) => "histogram",
        };
        eval.annotate(
            op,
            BinaryAnnotation::Incompatible(sample_type(left), sample_type(right)),
        );
    }
    Ok(result)
}

pub(super) fn evaluate(
    op: &str,
    left: Value,
    right: Value,
    m: &Matching,
    annotations: &mut AnnotationSink<'_>,
    histogram_budget: &mut usize,
) -> Result<Value> {
    let mut eval = BinaryEval {
        annotations,
        histogram_budget,
        keep_last_annotation: is_trim(op) || m.fill_left.is_some() || m.fill_right.is_some(),
        last_annotation: None,
    };
    let result = match (left, right) {
        (Value::Scalar(_), Value::Scalar(_)) if is_trim(op) => Err(Error::new(format!(
            "operator {op:?} not allowed for Scalar operations"
        ))),
        (Value::Scalar(a), Value::Scalar(b)) => {
            let (v, keep) = operation(op, a, b);
            Ok(Value::Scalar(if m.bool_ {
                u8::from(keep) as f64
            } else {
                v
            }))
        }
        (Value::Scalar(a), Value::Vector(v)) => scalar_vector(op, a, v, true, m.bool_, &mut eval),
        (Value::Vector(v), Value::Scalar(b)) => scalar_vector(op, b, v, false, m.bool_, &mut eval),
        (Value::Vector(l), Value::Vector(r)) => vector_vector(op, l, r, m, &mut eval),
        _ => Err(Error::new(
            "binary operation requires scalars/instant vectors",
        )),
    };
    if let Some(annotation) = eval.last_annotation {
        annotation.record(op, eval.annotations);
    }
    result
}
fn scalar_vector(
    op: &str,
    scalar: f64,
    v: Vec<InstantSample>,
    scalar_left: bool,
    bool_: bool,
    eval: &mut BinaryEval<'_, '_>,
) -> Result<Value> {
    let mut out = vec![];
    for mut s in v {
        let scalar = SampleValue::Float(scalar);
        let result = if scalar_left {
            sample_operation(op, &scalar, &s.value, eval)?
        } else {
            sample_operation(op, &s.value, &scalar, eval)?
        };
        let Some((value, keep)) = result else {
            continue;
        };
        if !keep && !bool_ {
            continue;
        }
        if bool_ {
            s.value = SampleValue::Float(u8::from(keep) as f64);
        } else if !comparison(op) {
            s.value = value;
        }
        if changes_metric_schema(op) || bool_ {
            s.drop_name = true;
        }
        out.push(s);
    }
    unique(&out)?;
    Ok(Value::Vector(out))
}
fn vector_vector(
    op: &str,
    l: Vec<InstantSample>,
    r: Vec<InstantSample>,
    m: &Matching,
    eval: &mut BinaryEval<'_, '_>,
) -> Result<Value> {
    if matches!(op, "and" | "or" | "unless") {
        let rkeys: BTreeSet<_> = r.iter().map(|s| signature(&s.labels, m)).collect();
        let lkeys: BTreeSet<_> = l.iter().map(|s| signature(&s.labels, m)).collect();
        let mut out: Vec<_> = l
            .into_iter()
            .filter(|s| match op {
                "and" => rkeys.contains(&signature(&s.labels, m)),
                "unless" => !rkeys.contains(&signature(&s.labels, m)),
                _ => true,
            })
            .collect();
        if op == "or" {
            out.extend(
                r.into_iter()
                    .filter(|s| !lkeys.contains(&signature(&s.labels, m))),
            );
        }
        return Ok(Value::Vector(out));
    }
    if (l.is_empty() || r.is_empty()) && m.fill_left.is_none() && m.fill_right.is_none() {
        return Ok(Value::Vector(vec![]));
    }
    let swapped = m.group == Some(false);
    let (many, one, fill_many, fill_one) = if swapped {
        (r, l, m.fill_right, m.fill_left)
    } else {
        (l, r, m.fill_left, m.fill_right)
    };
    let mut index = BTreeMap::new();
    for s in &one {
        let key = signature(&s.labels, m);
        if let Some(previous) = index.insert(key.clone(), s) {
            let mut duplicates = [previous.labels.to_string(), s.labels.to_string()];
            duplicates.sort();
            let side = if swapped { "left" } else { "right" };
            return Err(Error::new(format!("found duplicate series for the match group {key} on the {side} hand-side of the operation: [{}, {}];many-to-many matching not allowed: matching labels must be unique on one side",duplicates[0],duplicates[1])));
        }
    }
    let mut out = vec![];
    let mut seen = BTreeMap::new();
    let mut evaluate_pair = |key: Labels,
                             s: InstantSample,
                             other: &InstantSample,
                             seen: &mut BTreeMap<Labels, BTreeSet<Labels>>|
     -> Result<()> {
        let (a, b) = if swapped {
            (&other.value, &s.value)
        } else {
            (&s.value, &other.value)
        };
        let Some((value, keep)) = sample_operation(op, a, b, eval)? else {
            return Ok(());
        };
        let mut labels = s.labels;
        if changes_metric_schema(op) {
            drop_name(&mut labels);
        }
        if m.group.is_none() {
            if m.on {
                labels.retain(|k, _| k.listed_in(m.labels.as_deref().unwrap_or_default()));
            } else if let Some(ignore) = &m.labels {
                labels.retain(|k, _| !k.listed_in(ignore));
            }
        }
        for include in &m.include {
            if let Some(v) = other.labels.get(include) {
                set_label(&mut labels, include.clone(), v.clone());
            } else {
                labels.remove(include);
            }
        }
        // Record a valid comparison even when its predicate filters the row.
        if m.group.is_some() {
            if !seen.entry(key).or_default().insert(labels.clone()) {
                return Err(Error::new(
                    "multiple matches for labels: grouping labels must ensure unique matches",
                ));
            }
        } else if seen.insert(key, BTreeSet::new()).is_some() {
            return Err(Error::new("multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)"));
        }
        if !keep && !m.bool_ {
            return Ok(());
        }
        out.push(InstantSample {
            drop_name: m.bool_,
            labels,
            value: if m.bool_ {
                SampleValue::Float(u8::from(keep) as f64)
            } else {
                value
            },
        });
        Ok(())
    };
    for sample in many {
        let key = signature(&sample.labels, m);
        if let Some(other) = index.get(&key) {
            evaluate_pair(key, sample, other, &mut seen)?;
        } else if let Some(value) = fill_one {
            let fill = fill_sample(key.clone(), value);
            evaluate_pair(key, sample, &fill, &mut seen)?;
        }
    }
    if let Some(value) = fill_many {
        for sample in &one {
            let key = signature(&sample.labels, m);
            if !seen.contains_key(&key) {
                let fill = fill_sample(key.clone(), value);
                evaluate_pair(key, fill, sample, &mut seen)?;
            }
        }
    }
    unique(&out)?;
    Ok(Value::Vector(out))
}

fn fill_sample(labels: Labels, value: f64) -> InstantSample {
    InstantSample {
        labels,
        value: SampleValue::Float(value),
        drop_name: false,
    }
}

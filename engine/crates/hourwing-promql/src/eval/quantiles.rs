use super::Evaluator;
use crate::aggregate::quantile_out_of_range;
use crate::annotations::{general, invalid_quantile, metric_name};
use crate::histogram::{self, group_buckets, HistogramGroups};
use crate::parser::Expr;
use crate::{unique, Error, InstantSample, Labels, Result, SampleValue, SeriesSource, Value};

impl<S: SeriesSource> Evaluator<'_, S> {
    pub(super) fn histogram_quantiles(
        &mut self,
        node: usize,
        args: &[Expr],
        arg_positions: &[usize],
        values: Vec<Value>,
        t: i64,
    ) -> Result<Value> {
        let arg_position = |i| arg_positions.get(i).copied().unwrap_or_default();
        let mut values = values.into_iter();
        let vector = values.next().unwrap().vector()?;
        // A label name uses the literal bytes, including invalid UTF-8 escapes.
        let label = super::string_literal(&args[1])?.as_bytes();
        let quantiles = values
            .skip(1)
            .map(Value::scalar)
            .collect::<Result<Vec<_>>>()?;
        self.charge_work(vector.len().saturating_mul(quantiles.len()))?;
        for (i, &q) in quantiles.iter().enumerate() {
            if quantile_out_of_range(q).is_some() {
                self.annotations
                    .at(arg_position(i + 2))
                    .warning(invalid_quantile(q));
            }
        }

        let position = arg_position(0);
        let HistogramGroups {
            native,
            mut classic,
        } = group_buckets(vector, &mut self.annotations.at(position));
        let output_len = (native.len() + classic.len()).saturating_mul(quantiles.len());
        if output_len != 0 && label.is_empty() {
            // Prometheus reports an execution error when inserting an empty label name.
            return Err(Error::new(
                "unexpected error: runtime error: index out of range [0] with length 0",
            ));
        }
        self.charge(output_len)?;

        let invariant = args.iter().all(|arg| self.step_invariant(arg));
        let annotation_time = if invariant { self.scope_start } else { t };
        let mut annotations = self
            .annotations
            .quantile_step(node, position, annotation_time);
        let mut output = Vec::with_capacity(output_len);
        for q in quantiles {
            let label_value = quantile_label(q);
            for sample in &native {
                let hist = histogram::native(&sample.value).unwrap();
                let value =
                    histogram::quantile(hist, q, metric_name(&sample.labels), &mut annotations);
                output.push(with_label(&sample.labels, label, &label_value, value));
            }
            for (labels, buckets) in &mut classic {
                let value = histogram::classic::annotated_bucket_quantile(
                    q,
                    buckets,
                    metric_name(labels),
                    &mut annotations,
                );
                output.push(with_label(labels, label, &label_value, value));
            }
        }
        // A varying call materializes its series across the grid. A call
        // evaluated at only one time can pass duplicates to its parent.
        if self.range_scope && !invariant {
            unique(&output)?;
        }
        Ok(Value::Vector(output))
    }
}

fn quantile_label(q: f64) -> String {
    let mut text = general(if q == 0.0 { 0.0 } else { q }, None);
    if q.is_finite() && !text.contains(['.', 'e']) {
        text.push_str(".0");
    }
    text
}

fn with_label(labels: &Labels, label: &[u8], label_value: &str, value: f64) -> InstantSample {
    let mut labels = labels.clone();
    labels.insert_raw(label.into(), label_value.into());
    InstantSample {
        drop_name: true,
        labels,
        value: SampleValue::Float(value),
    }
}

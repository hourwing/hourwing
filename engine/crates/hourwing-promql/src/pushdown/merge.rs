//! Coordinator merger combining `TabletPartialBatch` payloads across tablets into standard
//! PromQL `Value::Vector` (instant) or `Value::Matrix` (range) outputs.

use super::accum::{FloatPartial, HistogramPartial};
use super::codec::{PartialStepState, TabletPartialBatch};
use super::plan::{PartialAggOp, PushdownSpec};
use super::{PushdownError, QueryMemoryBudget};
use crate::aggregate::rank;
use crate::{
    drop_name, unique, InstantSample, Labels, RangeSeries, Result, Sample, SampleValue, Value,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const COORD_GROUP_OVERHEAD: usize = 64;

/// Merge partial batches from multiple tablets into the final PromQL `Value::Vector` or
/// `Value::Matrix`, enforcing `budget` and matching `Evaluator` semantics bit-for-bit.
pub fn merge_tablet_partials(
    spec: &PushdownSpec,
    batches: &[TabletPartialBatch],
    budget: &QueryMemoryBudget,
) -> Result<Value> {
    try_merge_tablet_partials(spec, batches, budget).map_err(Into::into)
}

/// Structured-error variant of [`merge_tablet_partials`] returning [`PushdownError`].
pub fn try_merge_tablet_partials(
    spec: &PushdownSpec,
    batches: &[TabletPartialBatch],
    budget: &QueryMemoryBudget,
) -> std::result::Result<Value, PushdownError> {
    let effective_len = spec.effective_steps.len();
    let mut step_maps: Vec<BTreeMap<Labels, CoordStepAcc>> =
        (0..effective_len).map(|_| BTreeMap::new()).collect();
    let mut merged_bytes: usize =
        effective_len * std::mem::size_of::<BTreeMap<Labels, CoordStepAcc>>();
    budget.charge(merged_bytes)?;

    let merge_res: std::result::Result<Value, PushdownError> = (|| {
        for batch in batches {
            if batch.agg_op != spec.agg_op {
                return Err(PushdownError::Codec(format!(
                    "batch agg_op {:?} does not match PushdownSpec {:?}",
                    batch.agg_op, spec.agg_op
                )));
            }
            if batch.effective_steps as usize != effective_len
                || batch.step_invariant != spec.step_invariant
            {
                return Err(PushdownError::Codec(
                    "batch step grid metadata does not match PushdownSpec".into(),
                ));
            }

            let mut seen_batch_groups: BTreeSet<Labels> = BTreeSet::new();
            for group in &batch.groups {
                let key_labels = materialize_labels(&group.key_labels, &batch.exported_symbols)?;
                if !seen_batch_groups.insert(key_labels.clone()) {
                    return Err(PushdownError::Codec(
                        "duplicate group key inside single TabletPartialBatch".into(),
                    ));
                }
                if group.steps.is_empty() {
                    return Err(PushdownError::Codec(
                        "empty group steps in TabletPartialBatch".into(),
                    ));
                }
                let mut prev_step_idx: Option<u32> = None;
                for (step_idx, state) in &group.steps {
                    if let Some(prev) = prev_step_idx {
                        if *step_idx <= prev {
                            return Err(PushdownError::Codec(format!(
                                "non-increasing step_idx {step_idx} after {prev} in group"
                            )));
                        }
                    }
                    prev_step_idx = Some(*step_idx);
                    let sidx = *step_idx as usize;
                    if sidx >= effective_len {
                        return Err(PushdownError::Codec(format!(
                            "batch step_idx {sidx} out of range {effective_len}"
                        )));
                    }
                    let map = &mut step_maps[sidx];
                    if !map.contains_key(&key_labels) {
                        let key_cost = COORD_GROUP_OVERHEAD + labels_heap_bytes(&key_labels);
                        budget.charge(key_cost)?;
                        merged_bytes = merged_bytes.saturating_add(key_cost);
                        map.insert(key_labels.clone(), CoordStepAcc::Empty);
                    }
                    if let Some(acc) = map.get_mut(&key_labels) {
                        acc.merge_wire(
                            spec.agg_op,
                            state,
                            &batch.exported_symbols,
                            budget,
                            &mut merged_bytes,
                        )?;
                    }
                }
            }
        }

        let drops_name = spec.operand.drops_name();
        let mut step_vectors: Vec<Vec<InstantSample>> = Vec::with_capacity(effective_len);
        for map in &mut step_maps {
            let mut vec = finalize_step(spec.agg_op, drops_name, std::mem::take(map), budget)?;
            cleanup_vector(&mut vec)?;
            step_vectors.push(vec);
        }

        if spec.grid.is_instant() {
            let out = step_vectors.into_iter().next().unwrap_or_default();
            return Ok(Value::Vector(out));
        }

        // Range query: assemble `Value::Matrix` sorted by `Labels`, skipping empty steps.
        let mut matrix_groups: BTreeMap<Labels, Vec<Sample>> = BTreeMap::new();
        for (idx, &ts) in spec.eval_timestamps.iter().enumerate() {
            let source_vec = if spec.step_invariant {
                &step_vectors[0]
            } else {
                &step_vectors[idx]
            };
            for s in source_vec {
                let sample_bytes = std::mem::size_of::<Sample>();
                if let Some(samples) = matrix_groups.get_mut(&s.labels) {
                    budget.charge(sample_bytes)?;
                    merged_bytes = merged_bytes.saturating_add(sample_bytes);
                    samples.push(Sample {
                        timestamp: ts,
                        start_timestamp: 0,
                        value: s.value.clone(),
                    });
                } else {
                    let cost = COORD_GROUP_OVERHEAD + labels_heap_bytes(&s.labels) + sample_bytes;
                    budget.charge(cost)?;
                    merged_bytes = merged_bytes.saturating_add(cost);
                    matrix_groups.insert(
                        s.labels.clone(),
                        vec![Sample {
                            timestamp: ts,
                            start_timestamp: 0,
                            value: s.value.clone(),
                        }],
                    );
                }
            }
        }

        let matrix = matrix_groups
            .into_iter()
            .map(|(labels, samples)| RangeSeries {
                drop_name: false,
                labels,
                samples,
                window_start: spec.grid.start,
                window_end: spec.grid.end,
            })
            .collect();
        Ok(Value::Matrix(matrix))
    })();

    for map in &mut step_maps {
        for acc in map.values_mut() {
            acc.release_extra(budget);
        }
    }
    budget.release(merged_bytes);

    merge_res
}

enum CoordStepAcc {
    Empty,
    Count(u64),
    GroupPresent,
    Extrema(f64),
    FloatAgg(FloatPartial),
    HistAgg(Box<HistogramPartial>),
    Conflict,
    Ranked(Vec<InstantSample>),
}

impl CoordStepAcc {
    fn release_extra(&mut self, budget: &QueryMemoryBudget) {
        if let Self::HistAgg(mut hp) = std::mem::replace(self, Self::Empty) {
            hp.release_all(budget);
        }
    }

    fn merge_wire(
        &mut self,
        agg_op: PartialAggOp,
        wire: &PartialStepState,
        symbols: &[String],
        budget: &QueryMemoryBudget,
        merged_bytes: &mut usize,
    ) -> std::result::Result<(), PushdownError> {
        match (agg_op, wire) {
            (PartialAggOp::Sum | PartialAggOp::Avg, PartialStepState::Conflict) => {
                self.release_extra(budget);
                *self = Self::Conflict;
            }
            (PartialAggOp::Count, PartialStepState::Count(n)) => match self {
                Self::Empty => *self = Self::Count(*n),
                Self::Count(cur) => *cur = cur.saturating_add(*n),
                _ => {}
            },
            (PartialAggOp::Group, PartialStepState::GroupPresent) => {
                *self = Self::GroupPresent;
            }
            (PartialAggOp::Min | PartialAggOp::Max, PartialStepState::Extrema(v)) => {
                let is_min = agg_op == PartialAggOp::Min;
                match self {
                    Self::Empty => *self = Self::Extrema(*v),
                    Self::Extrema(cur) => {
                        if cur.is_nan() || (if is_min { *v < *cur } else { *v > *cur }) {
                            *cur = *v;
                        }
                    }
                    _ => {}
                }
            }
            (PartialAggOp::Sum | PartialAggOp::Avg, PartialStepState::FloatAgg(fp)) => match self {
                Self::Conflict => {}
                Self::Empty => *self = Self::FloatAgg(*fp),
                Self::FloatAgg(cur) => cur.merge(fp),
                Self::HistAgg(_) => {
                    self.release_extra(budget);
                    *self = Self::Conflict;
                }
                _ => {}
            },
            (PartialAggOp::Sum | PartialAggOp::Avg, PartialStepState::HistAgg(hp)) => match self {
                Self::Conflict => {}
                Self::FloatAgg(_) => {
                    *self = Self::Conflict;
                }
                Self::Empty => {
                    let mut cloned = (**hp).clone();
                    cloned.tracked_bytes = 0;
                    let bytes = cloned.estimated_bytes();
                    budget.charge(bytes)?;
                    cloned.tracked_bytes = bytes;
                    *self = Self::HistAgg(Box::new(cloned));
                }
                Self::HistAgg(cur) => {
                    let mut rhs = (**hp).clone();
                    rhs.tracked_bytes = 0;
                    let compatible = cur.merge_partial(&mut rhs, budget)?;
                    if !compatible {
                        self.release_extra(budget);
                        *self = Self::Conflict;
                    }
                }
                _ => {}
            },
            (PartialAggOp::TopK(_) | PartialAggOp::BottomK(_), PartialStepState::Ranked(cands)) => {
                if matches!(self, Self::Empty) {
                    *self = Self::Ranked(Vec::new());
                }
                if let Self::Ranked(vec) = self {
                    for cand in cands {
                        let labels = materialize_labels(&cand.labels, symbols)?;
                        let cost =
                            std::mem::size_of::<InstantSample>() + labels_heap_bytes(&labels);
                        budget.charge(cost)?;
                        *merged_bytes = merged_bytes.saturating_add(cost);
                        vec.push(InstantSample {
                            labels,
                            value: SampleValue::Float(cand.value),
                            drop_name: false,
                        });
                    }
                }
            }
            _ => {
                return Err(PushdownError::Codec(
                    "mismatched PartialStepState variant for PartialAggOp".into(),
                ));
            }
        }
        Ok(())
    }
}

fn finalize_step(
    agg_op: PartialAggOp,
    drops_name: bool,
    groups: BTreeMap<Labels, CoordStepAcc>,
    budget: &QueryMemoryBudget,
) -> std::result::Result<Vec<InstantSample>, PushdownError> {
    let mut out = Vec::with_capacity(groups.len());
    for (labels, acc) in groups {
        match acc {
            CoordStepAcc::Empty | CoordStepAcc::Conflict => continue,
            CoordStepAcc::Count(n) => out.push(InstantSample {
                labels,
                value: SampleValue::Float(n as f64),
                drop_name: drops_name,
            }),
            CoordStepAcc::GroupPresent => out.push(InstantSample {
                labels,
                value: SampleValue::Float(1.0),
                drop_name: drops_name,
            }),
            CoordStepAcc::Extrema(v) => out.push(InstantSample {
                labels,
                value: SampleValue::Float(v),
                drop_name: drops_name,
            }),
            CoordStepAcc::FloatAgg(fp) => {
                let is_avg = agg_op == PartialAggOp::Avg;
                out.push(InstantSample {
                    labels,
                    value: SampleValue::Float(fp.finalize(is_avg)),
                    drop_name: drops_name,
                });
            }
            CoordStepAcc::HistAgg(mut hp) => {
                let is_avg = agg_op == PartialAggOp::Avg;
                hp.release_all(budget);
                let hist = hp.finalize(is_avg)?;
                out.push(InstantSample {
                    labels,
                    value: SampleValue::Histogram(Arc::new(hist)),
                    drop_name: drops_name,
                });
            }
            CoordStepAcc::Ranked(mut cands) => {
                let (k, is_topk) = match agg_op {
                    PartialAggOp::TopK(k) => (k, true),
                    PartialAggOp::BottomK(k) => (k, false),
                    _ => (0, true),
                };
                for c in &mut cands {
                    c.drop_name = drops_name;
                }
                rank(&mut cands, is_topk);
                out.extend(cands.into_iter().take(k));
            }
        }
    }
    Ok(out)
}

fn cleanup_vector(vector: &mut [InstantSample]) -> Result<()> {
    for sample in vector.iter_mut() {
        if sample.drop_name {
            drop_name(&mut sample.labels);
            sample.drop_name = false;
        }
    }
    unique(vector)
}

fn materialize_labels(
    pairs: &[(u32, u32)],
    symbols: &[String],
) -> std::result::Result<Labels, PushdownError> {
    let mut labels = Labels::new();
    for &(k, v) in pairs {
        let k_str = symbols
            .get(k as usize)
            .ok_or_else(|| PushdownError::Codec(format!("symbol index {k} out of bounds")))?;
        let v_str = symbols
            .get(v as usize)
            .ok_or_else(|| PushdownError::Codec(format!("symbol index {v} out of bounds")))?;
        if !v_str.is_empty() {
            labels.insert(k_str.clone(), v_str.clone());
        }
    }
    Ok(labels)
}

fn labels_heap_bytes(labels: &Labels) -> usize {
    labels
        .iter()
        .map(|(k, v)| 32 + k.as_bytes().len() + v.len())
        .sum()
}

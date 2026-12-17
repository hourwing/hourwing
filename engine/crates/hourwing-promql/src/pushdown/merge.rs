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
        if let Some(value) = instant_extrema(spec, batches, budget)? {
            return Ok(value);
        }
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

// Large single-key vectors used to build and copy a complete Labels tree
// for every input group, including duplicates across tablets. Borrow the
// actual strings until the last reduction, then allocate each output once.
fn instant_extrema(
    spec: &PushdownSpec,
    batches: &[TabletPartialBatch],
    budget: &QueryMemoryBudget,
) -> std::result::Result<Option<Value>, PushdownError> {
    let [name] = spec.grouping.labels.as_slice() else {
        return Ok(None);
    };
    if !spec.grid.is_instant()
        || spec.step_invariant
        || spec.effective_steps.len() != 1
        || spec.grouping.without
        || name.starts_with("__")
        || !matches!(spec.agg_op, PartialAggOp::Min | PartialAggOp::Max)
    {
        return Ok(None);
    }
    // Unusual or malformed shapes go through the general validator. Check
    // the entire shape before charging anything to avoid double accounting.
    for batch in batches {
        if batch.agg_op != spec.agg_op || batch.effective_steps != 1 || batch.step_invariant {
            return Ok(None);
        }
        for g in &batch.groups {
            let [(k, v)] = g.key_labels.as_slice() else {
                return Ok(None);
            };
            if batch.exported_symbols.get(*k as usize) != Some(name)
                || batch
                    .exported_symbols
                    .get(*v as usize)
                    .is_none_or(String::is_empty)
                || !matches!(g.steps.as_slice(), [(0, PartialStepState::Extrema(_))])
            {
                return Ok(None);
            }
        }
    }
    let mut winners = Winners::new(name, spec.agg_op, budget);
    for (i, batch) in batches.iter().enumerate() {
        for g in &batch.groups {
            let key = batch.exported_symbols[g.key_labels[0].1 as usize].as_str();
            let PartialStepState::Extrema(value) = &g.steps[0].1 else {
                return Ok(None);
            };
            winners.insert(i, key, *value)?;
        }
    }
    Ok(Some(winners.finish()))
}

/// Merge one validated one-label instant frame at a time, in tablet order.
/// The caller retains the frames under its input budget. Only the current
/// dictionary and one winner per distinct output group need extra space.
pub fn merge_extrema_frames(
    op: PartialAggOp,
    name: &str,
    frames: &[Vec<u8>],
    budget: &QueryMemoryBudget,
) -> std::result::Result<(Value, Vec<usize>), PushdownError> {
    let (winners, counts) = frame_winners(op, name, frames, budget)?;
    Ok((winners.finish(), counts))
}

/// One sorted instant vector with a common label name. The empty key is
/// the group with no label. Keep offsets into one UTF-8 buffer so the
/// coordinator can release the peer frames before encoding the response.
pub struct CompactExtrema {
    name: String,
    keys: String,
    rows: Vec<(usize, f64)>,
}

impl CompactExtrema {
    /// Validate every frame and reduce in tablet order, including rows
    /// beyond a caller's output limit.
    pub fn merge(
        op: PartialAggOp,
        name: &str,
        frames: &[Vec<u8>],
        budget: &QueryMemoryBudget,
    ) -> std::result::Result<(Self, Vec<usize>), PushdownError> {
        let (mut winners, counts) = frame_winners(op, name, frames, budget)?;
        let mut keys = String::with_capacity(winners.map.keys().map(|k| k.len()).sum());
        let mut rows = Vec::with_capacity(winners.map.len());
        for (key, (_, value)) in std::mem::take(&mut winners.map) {
            keys.push_str(key);
            rows.push((keys.len(), value));
        }
        Ok((
            Self {
                name: name.to_owned(),
                keys,
                rows,
            },
            counts,
        ))
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, f64)> {
        let mut start = 0;
        self.rows.iter().map(move |&(end, value)| {
            let key = &self.keys[start..end];
            start = end;
            (key, value)
        })
    }

    /// Retain the logical vector charge even when the packed representation
    /// takes less memory. Include actual allocation capacities as a floor.
    pub fn result_bytes(&self) -> usize {
        let absent = usize::from(self.rows.first().is_some_and(|row| row.0 == 0));
        let labels = self.rows.len() - absent;
        let logical = self.rows.len() * size_of::<InstantSample>()
            + labels * (size_of::<crate::LabelName>() + self.name.len() + size_of::<String>())
            + self.keys.len();
        let physical = self.keys.capacity()
            + self.name.capacity()
            + self.rows.capacity() * size_of::<(usize, f64)>();
        logical.max(physical)
    }
}

fn frame_winners<'a>(
    op: PartialAggOp,
    name: &'a str,
    frames: &'a [Vec<u8>],
    budget: &'a QueryMemoryBudget,
) -> std::result::Result<(Winners<'a>, Vec<usize>), PushdownError> {
    if !matches!(op, PartialAggOp::Min | PartialAggOp::Max)
        || name.is_empty()
        || name.starts_with("__")
    {
        return Err(PushdownError::Codec("invalid instant grouping".into()));
    }
    let mut winners = Winners::new(name, op, budget);
    let mut counts = Vec::with_capacity(frames.len());
    for (i, frame) in frames.iter().enumerate() {
        counts.push(super::codec::visit_extrema(
            frame,
            op,
            name,
            budget,
            |key, value| winners.insert(i, key, value),
        )?);
    }
    Ok((winners, counts))
}

struct Winners<'a> {
    name: &'a str,
    op: PartialAggOp,
    budget: &'a QueryMemoryBudget,
    charged: usize,
    map: BTreeMap<&'a str, (usize, f64)>,
}

impl Drop for Winners<'_> {
    fn drop(&mut self) {
        self.budget.release(self.charged);
    }
}

impl<'a> Winners<'a> {
    fn new(name: &'a str, op: PartialAggOp, budget: &'a QueryMemoryBudget) -> Self {
        Self {
            name,
            op,
            budget,
            charged: 0,
            map: BTreeMap::new(),
        }
    }

    fn insert(
        &mut self,
        i: usize,
        key: &'a str,
        value: f64,
    ) -> std::result::Result<(), PushdownError> {
        match self.map.entry(key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                // Same accounting as COORD_GROUP_OVERHEAD + labels_heap_bytes.
                let bytes = COORD_GROUP_OVERHEAD + 32 + self.name.len() + key.len();
                self.budget.charge(bytes)?;
                self.charged += bytes;
                entry.insert((i, value));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let (last, previous) = entry.get_mut();
                if *last == i {
                    return Err(PushdownError::Codec(
                        "duplicate group key inside single TabletPartialBatch".into(),
                    ));
                }
                *last = i;
                merge_extremum(previous, value, self.op);
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Value {
        // All labels have the same non-metric name. Map order and uniqueness
        // are therefore exactly those of the final PromQL label sets.
        let result = std::mem::take(&mut self.map)
            .into_iter()
            .map(|(key, (_, value))| {
                let mut labels = Labels::new();
                if !key.is_empty() {
                    labels.insert(self.name.to_owned(), key.to_owned());
                }
                InstantSample {
                    labels,
                    value: SampleValue::Float(value),
                    drop_name: false,
                }
            })
            .collect();
        Value::Vector(result)
    }
}

fn merge_extremum(current: &mut f64, next: f64, op: PartialAggOp) {
    if current.is_nan()
        || (if op == PartialAggOp::Min {
            next < *current
        } else {
            next > *current
        })
    {
        *current = next;
    }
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
            (PartialAggOp::Min | PartialAggOp::Max, PartialStepState::Extrema(v)) => match self {
                Self::Empty => *self = Self::Extrema(*v),
                Self::Extrema(cur) => merge_extremum(cur, *v, agg_op),
                _ => {}
            },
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pushdown::{analyze_pushdown, ExportedGroupPartial, PushdownPlan, QueryGrid};

    fn batch(op: PartialAggOp, keys: &[(&str, f64)]) -> TabletPartialBatch {
        let mut b = TabletPartialBatch::empty(op, 1, false);
        b.exported_symbols.push("zone".into());
        for (k, v) in keys {
            let i = b.exported_symbols.len() as u32;
            b.exported_symbols.push((*k).into());
            b.groups.push(ExportedGroupPartial {
                key_labels: vec![(0, i)],
                steps: vec![(0, PartialStepState::Extrema(*v))],
            });
        }
        b
    }

    #[test]
    fn window_instant_extrema_frames_mix_encoders_and_validate_every_record() {
        let op = PartialAggOp::Max;
        let groups = [("", -1.0), ("zone", -0.), ("西", f64::NAN)];
        let encode = |limit| {
            TabletPartialBatch::encode_instant_extrema(op, "zone", groups.into_iter(), limit)
        };
        let frame = encode(1024).unwrap();
        assert_eq!(encode(frame.len()).unwrap(), frame);
        assert!(encode(frame.len() - 1).is_none());
        let legacy = batch(op, &[("西", 2.), ("zone", 0.)]).encode_bytes();
        let empty = TabletPartialBatch::empty(op, 1, false).encode_bytes();
        let frames = [frame.clone(), empty, legacy];
        let budget = QueryMemoryBudget::unlimited();
        let (Value::Vector(rows), counts) =
            merge_extrema_frames(op, "zone", &frames, &budget).unwrap()
        else {
            panic!()
        };
        assert_eq!(counts, [3, 0, 2]);
        let (packed, packed_counts) = CompactExtrema::merge(op, "zone", &frames, &budget).unwrap();
        assert_eq!(packed_counts, counts);
        assert_eq!(packed.name(), "zone");
        assert_eq!(
            packed
                .iter()
                .map(|(key, v)| (key, v.to_bits()))
                .collect::<Vec<_>>(),
            [
                ("", (-1.0_f64).to_bits()),
                ("zone", (-0.0_f64).to_bits()),
                ("西", 2.0_f64.to_bits())
            ]
        );
        assert_eq!(rows.len(), 3);
        assert!(rows[0].labels.is_empty());
        assert_eq!(rows[1].labels["zone"], "zone");
        assert_eq!(rows[2].labels["zone"], "西");
        for (row, v) in rows.iter().zip([-1.0_f64, -0., 2.]) {
            let SampleValue::Float(actual) = row.value else {
                panic!()
            };
            assert_eq!(actual.to_bits(), v.to_bits());
        }
        assert_eq!(budget.used_bytes(), 0);
        let tight = QueryMemoryBudget::new(budget.peak_bytes() - 1);
        assert!(matches!(
            CompactExtrema::merge(op, "zone", &frames, &tight),
            Err(PushdownError::MemoryBudgetExceeded { .. })
        ));
        assert_eq!(tight.used_bytes(), 0);
        assert!(matches!(
            merge_extrema_frames(op, "zone", &frames, &tight),
            Err(PushdownError::MemoryBudgetExceeded { .. })
        ));
        assert_eq!(tight.used_bytes(), 0);
        for end in 0..frame.len() {
            assert!(merge_extrema_frames(op, "zone", &[frame[..end].to_vec()], &budget).is_err());
            assert_eq!(budget.used_bytes(), 0);
        }
        let mut trailing = frame.clone();
        trailing.push(0);
        let mut wrong_step = frame.clone();
        wrong_step[frame.len() - 13] = 1;
        let mut wrong_state = frame.clone();
        wrong_state[frame.len() - 9] = 1;
        for bad in [
            trailing,
            wrong_step,
            wrong_state,
            batch(op, &[("a", 1.), ("a", 1.)]).encode_bytes(),
        ] {
            assert!(merge_extrema_frames(op, "zone", &[bad], &budget).is_err());
            assert_eq!(budget.used_bytes(), 0);
        }
        assert!(merge_extrema_frames(op, "wrong", &frames, &budget).is_err());
        assert!(merge_extrema_frames(PartialAggOp::Min, "zone", &frames, &budget).is_err());
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn window_instant_extrema_share_text_keys_preserve_ties_and_release_budget() {
        for (op, name, want) in [
            (PartialAggOp::Min, "min", 1.),
            (PartialAggOp::Max, "max", 2.),
        ] {
            let expr = crate::parser::parse(&format!("{name} by (zone) (max_over_time(temp[1m]))"))
                .unwrap();
            let PushdownPlan::PartialAgg(spec) = analyze_pushdown(
                &expr,
                QueryGrid::new(100_000, 100_000, 0, 300_000, 60_000),
                false,
            )
            .unwrap() else {
                panic!()
            };
            let batches = [
                batch(op, &[("b", -0.), ("a", f64::NAN), ("c", 2.)]),
                batch(op, &[("c", 1.), ("a", 3.), ("b", 0.)]),
            ];
            let budget = QueryMemoryBudget::unlimited();
            let Value::Vector(v) = try_merge_tablet_partials(&spec, &batches, &budget).unwrap()
            else {
                panic!()
            };
            assert_eq!(v.len(), 3);
            for (row, (key, val)) in v.iter().zip([("a", 3.0_f64), ("b", -0.), ("c", want)]) {
                assert_eq!(row.labels.get("zone").unwrap(), key);
                let SampleValue::Float(actual) = row.value else {
                    panic!()
                };
                assert_eq!(actual.to_bits(), val.to_bits());
                assert!(!row.drop_name);
            }
            assert_eq!(budget.used_bytes(), 0);
            let limit = QueryMemoryBudget::new(budget.peak_bytes() - 1);
            assert!(matches!(
                try_merge_tablet_partials(&spec, &batches, &limit),
                Err(PushdownError::MemoryBudgetExceeded { .. })
            ));
            assert_eq!(limit.used_bytes(), 0);
            let duplicate = batch(op, &[("a", 2.), ("a", 2.)]);
            assert!(matches!(
                try_merge_tablet_partials(&spec, &[duplicate], &budget),
                Err(PushdownError::Codec(_))
            ));
            assert_eq!(budget.used_bytes(), 0);
        }
    }
}

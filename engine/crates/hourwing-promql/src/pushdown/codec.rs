//! Lossless wire representation and validated binary codec for `TabletPartialBatch`.

use super::accum::{
    CompBucketSide, FloatPartial, HistogramMeanState, HistogramPartial, VALID_FLOAT_FLAGS_MASK,
};
use super::plan::PartialAggOp;
use super::{PushdownError, QueryMemoryBudget};
use hourwing_remote::histogram::{ResetHint, CUSTOM_BUCKETS_SCHEMA};
use std::collections::BTreeSet;

const WIRE_MAGIC: &[u8; 4] = b"HWPB";
const WIRE_VERSION: u8 = 1;

const STATE_COUNT: u8 = 1;
const STATE_GROUP_PRESENT: u8 = 2;
const STATE_EXTREMA: u8 = 3;
const STATE_FLOAT_AGG: u8 = 4;
const STATE_HIST_AGG: u8 = 5;
const STATE_CONFLICT: u8 = 6;
const STATE_RANKED: u8 = 7;

/// Ranked candidate exported over the wire for `topk` / `bottomk`.
///
/// Each `(u32, u32)` pair indexes into the enclosing `TabletPartialBatch::exported_symbols`.
#[derive(Debug, Clone, PartialEq)]
pub struct ExportedRankedCandidate {
    pub value: f64,
    pub labels: Vec<(u32, u32)>,
}

/// Wire-serializable per-step partial accumulator state for one surviving group.
#[derive(Debug, Clone)]
pub enum PartialStepState {
    Count(u64),
    GroupPresent,
    Extrema(f64),
    FloatAgg(FloatPartial),
    HistAgg(Box<HistogramPartial>),
    /// Tombstone recording intra-tablet float+histogram mix or exponential+custom histogram schema
    /// mix so the coordinator suppresses this `(group, step)` across all tablets.
    Conflict,
    Ranked(Vec<ExportedRankedCandidate>),
}

impl PartialStepState {
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Count(_)
            | Self::GroupPresent
            | Self::Extrema(_)
            | Self::FloatAgg(_)
            | Self::Conflict => 0,
            Self::HistAgg(h) => h.estimated_bytes(),
            Self::Ranked(cands) => cands
                .iter()
                .map(|c| {
                    std::mem::size_of::<ExportedRankedCandidate>()
                        + c.labels.len() * std::mem::size_of::<(u32, u32)>()
                })
                .sum(),
        }
    }
}

/// Exported partial state for one surviving group on a tablet.
#[derive(Debug, Clone)]
pub struct ExportedGroupPartial {
    /// Byte-sorted `(name_idx, value_idx)` indices into `TabletPartialBatch::exported_symbols`.
    pub key_labels: Vec<(u32, u32)>,
    /// Sparse strictly-increasing `(step_index, state)` entries for active steps.
    pub steps: Vec<(u32, PartialStepState)>,
}

impl ExportedGroupPartial {
    pub fn heap_bytes(&self) -> usize {
        self.key_labels.len() * std::mem::size_of::<(u32, u32)>()
            + self.steps.len() * std::mem::size_of::<(u32, PartialStepState)>()
            + self
                .steps
                .iter()
                .map(|(_, s)| s.heap_bytes())
                .sum::<usize>()
    }
}

/// Compact cross-node partial aggregation payload produced by one tablet.
///
/// Only `SymbolId`s referenced by surviving output group keys (or retained `topk`/`bottomk`
/// winners) are materialized in `exported_symbols`, shrinking 1,000,000 high-cardinality series
/// down to e.g. 20 group keys and 21 strings.
#[derive(Debug, Clone)]
pub struct TabletPartialBatch {
    pub agg_op: PartialAggOp,
    pub effective_steps: u32,
    pub step_invariant: bool,
    pub exported_symbols: Vec<String>,
    pub groups: Vec<ExportedGroupPartial>,
}

struct DecodeBudgetTracker<'a> {
    budget: &'a QueryMemoryBudget,
    charged: usize,
}

impl<'a> DecodeBudgetTracker<'a> {
    const fn new(budget: &'a QueryMemoryBudget) -> Self {
        Self { budget, charged: 0 }
    }

    fn charge(&mut self, bytes: usize) -> Result<(), PushdownError> {
        self.budget.charge(bytes)?;
        self.charged = self.charged.saturating_add(bytes);
        Ok(())
    }

    fn commit(mut self) {
        self.charged = 0;
    }
}

impl Drop for DecodeBudgetTracker<'_> {
    fn drop(&mut self) {
        self.budget.release(self.charged);
    }
}

impl TabletPartialBatch {
    pub fn empty(agg_op: PartialAggOp, effective_steps: usize, step_invariant: bool) -> Self {
        Self {
            agg_op,
            effective_steps: effective_steps as u32,
            step_invariant,
            exported_symbols: Vec::new(),
            groups: Vec::new(),
        }
    }

    pub fn heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self
                .exported_symbols
                .iter()
                .map(|s| std::mem::size_of::<String>() + s.len())
                .sum::<usize>()
            + self.groups.len() * std::mem::size_of::<ExportedGroupPartial>()
            + self
                .groups
                .iter()
                .map(ExportedGroupPartial::heap_bytes)
                .sum::<usize>()
    }

    fn write_header(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(WIRE_MAGIC);
        out.push(WIRE_VERSION);
        let (agg_tag, k) = self.agg_op.wire_tag_and_k();
        out.push(agg_tag);
        put_u32(out, k);
        put_u32(out, self.effective_steps);
        out.push(u8::from(self.step_invariant));
    }

    /// Emit the standard one-step batch directly from distinct, borrowed
    /// key/value pairs. An empty key denotes an omitted grouping label.
    pub fn encode_instant_extrema<'a>(
        op: PartialAggOp,
        name: &str,
        groups: impl Iterator<Item = (&'a str, f64)> + Clone,
        limit: usize,
    ) -> Option<Vec<u8>> {
        if !matches!(op, PartialAggOp::Min | PartialAggOp::Max) || name.is_empty() {
            return None;
        }
        // Header and the two counts, followed by the shared label name.
        let mut bytes = 23usize.checked_add(4 + name.len())?;
        let mut symbols = 1u32;
        let mut count = 0u32;
        for (key, _) in groups.clone() {
            count = count.checked_add(1)?;
            // Pair count, step count, step number, state tag and float.
            bytes = bytes.checked_add(if key.is_empty() { 21 } else { 29 })?;
            if !key.is_empty() && key != name {
                bytes = bytes.checked_add(4 + key.len())?;
                symbols = symbols.checked_add(1)?;
            }
        }
        if bytes > limit || bytes > u32::MAX as usize {
            return None;
        }
        let mut out = Vec::with_capacity(bytes);
        Self::empty(op, 1, false).write_header(&mut out);
        put_u32(&mut out, symbols);
        put_u32(&mut out, name.len() as u32);
        out.extend_from_slice(name.as_bytes());
        for (key, _) in groups.clone() {
            if !key.is_empty() && key != name {
                put_u32(&mut out, key.len() as u32);
                out.extend_from_slice(key.as_bytes());
            }
        }
        put_u32(&mut out, count);
        let mut index = 0;
        for (key, value) in groups {
            if key.is_empty() {
                put_label_pairs(&mut out, &[]);
            } else if key == name {
                put_label_pairs(&mut out, &[(0, 0)]);
            } else {
                index += 1;
                put_label_pairs(&mut out, &[(0, index)]);
            }
            put_u32(&mut out, 1);
            put_u32(&mut out, 0);
            encode_step_state(&mut out, &PartialStepState::Extrema(value));
        }
        debug_assert_eq!(bytes, out.len());
        Some(out)
    }

    /// Encode this partial batch into a compact lossless binary frame preserving IEEE-754 bit
    /// patterns (`NaN` payloads, `+/-Inf`, `-0.0`, sparse histogram compensations, and finite
    /// overflow weighted-mean fallbacks).
    pub fn encode_bytes(&self) -> Vec<u8> {
        let mut out =
            Vec::with_capacity(64 + self.exported_symbols.len() * 16 + self.groups.len() * 32);
        self.write_header(&mut out);

        put_u32(&mut out, self.exported_symbols.len() as u32);
        for sym in &self.exported_symbols {
            put_u32(&mut out, sym.len() as u32);
            out.extend_from_slice(sym.as_bytes());
        }

        put_u32(&mut out, self.groups.len() as u32);
        for group in &self.groups {
            put_label_pairs(&mut out, &group.key_labels);
            put_u32(&mut out, group.steps.len() as u32);
            for (step_idx, state) in &group.steps {
                put_u32(&mut out, *step_idx);
                encode_step_state(&mut out, state);
            }
        }
        out
    }

    /// Decode a binary frame produced by `encode_bytes` without external memory budget constraints.
    pub fn decode_bytes(bytes: &[u8]) -> Result<Self, PushdownError> {
        Self::decode_bytes_bounded(bytes, &QueryMemoryBudget::unlimited())
    }

    /// Decode a binary frame produced by `encode_bytes`, charging allocations against `budget`
    /// and rolling back 100% of charged bytes if decoding fails for any reason.
    pub fn decode_bytes_bounded(
        bytes: &[u8],
        budget: &QueryMemoryBudget,
    ) -> Result<Self, PushdownError> {
        let mut tracker = DecodeBudgetTracker::new(budget);
        let mut r = Reader { b: bytes, pos: 0 };

        let (agg_op, effective_steps, step_invariant) = r.header()?;
        tracker.charge(std::mem::size_of::<Self>())?;

        let sym_count = r.bounded_len(4)?;
        tracker.charge(sym_count.saturating_mul(std::mem::size_of::<String>()))?;
        let mut exported_symbols = Vec::with_capacity(sym_count);
        for _ in 0..sym_count {
            let text = r.symbol()?;
            tracker.charge(text.len())?;
            exported_symbols.push(text.to_owned());
        }
        let sym_limit = exported_symbols.len() as u32;

        let group_count = r.bounded_len(8)?;
        if group_count > 0 && effective_steps == 0 {
            return Err(PushdownError::Codec(
                "non-empty groups with effective_steps == 0".into(),
            ));
        }
        tracker.charge(group_count.saturating_mul(std::mem::size_of::<ExportedGroupPartial>()))?;
        let mut groups = Vec::with_capacity(group_count);
        let mut seen_group_keys: BTreeSet<Vec<(u32, u32)>> = BTreeSet::new();
        for _ in 0..group_count {
            let key_labels = read_label_pairs(&mut r, sym_limit, &exported_symbols, &mut tracker)?;
            if !seen_group_keys.insert(key_labels.clone()) {
                return Err(PushdownError::Codec(
                    "duplicate group key in TabletPartialBatch".into(),
                ));
            }
            let step_len = r.bounded_len(5)?;
            if step_len == 0 || (step_len as u64) > u64::from(effective_steps) {
                return Err(PushdownError::Codec(format!(
                    "invalid group step count {step_len} for effective_steps {effective_steps}"
                )));
            }
            tracker
                .charge(step_len.saturating_mul(std::mem::size_of::<(u32, PartialStepState)>()))?;
            let mut steps = Vec::with_capacity(step_len);
            let mut prev_step_idx: Option<u32> = None;
            for _ in 0..step_len {
                let step_idx = r.u32()?;
                if step_idx >= effective_steps {
                    return Err(PushdownError::Codec(format!(
                        "step index {step_idx} >= effective_steps {effective_steps}"
                    )));
                }
                if let Some(prev) = prev_step_idx {
                    if step_idx <= prev {
                        return Err(PushdownError::Codec(format!(
                            "non-increasing step index {step_idx} after {prev}"
                        )));
                    }
                }
                prev_step_idx = Some(step_idx);
                let state =
                    decode_step_state(&mut r, agg_op, sym_limit, &exported_symbols, &mut tracker)?;
                steps.push((step_idx, state));
            }
            groups.push(ExportedGroupPartial { key_labels, steps });
        }

        if r.pos != r.b.len() {
            return Err(PushdownError::Codec("trailing bytes after batch".into()));
        }

        tracker.commit();
        Ok(Self {
            agg_op,
            effective_steps,
            step_invariant,
            exported_symbols,
            groups,
        })
    }
}

// The coordinator borrows keys from one validated frame at a time. Its
// winner map also rejects duplicate keys by text, even with aliased IDs.
pub(super) fn visit_extrema<'a>(
    bytes: &'a [u8],
    op: PartialAggOp,
    label: &str,
    budget: &QueryMemoryBudget,
    mut visit: impl FnMut(&'a str, f64) -> Result<(), PushdownError>,
) -> Result<usize, PushdownError> {
    let invalid = || PushdownError::Codec("invalid instant extremum".into());
    let mut r = Reader { b: bytes, pos: 0 };
    if r.header()? != (op, 1, false) {
        return Err(invalid());
    }
    let mut scratch = DecodeBudgetTracker::new(budget);
    let symbols = r.bounded_len(4)?;
    scratch.charge(symbols.saturating_mul(std::mem::size_of::<&str>()))?;
    let mut names = Vec::with_capacity(symbols);
    for _ in 0..symbols {
        names.push(r.symbol()?);
    }
    let groups = r.bounded_len(21)?;
    for _ in 0..groups {
        let key = match r.u32()? {
            0 => "",
            1 => {
                let name = names.get(r.u32()? as usize).ok_or_else(invalid)?;
                let value = names.get(r.u32()? as usize).ok_or_else(invalid)?;
                if *name != label || value.is_empty() {
                    return Err(invalid());
                }
                *value
            }
            _ => return Err(invalid()),
        };
        if r.u32()? != 1 || r.u32()? != 0 || r.u8()? != STATE_EXTREMA {
            return Err(invalid());
        }
        visit(key, r.f64()?)?;
    }
    if r.remaining() != 0 {
        return Err(invalid());
    }
    Ok(groups)
}

fn encode_bucket_side(out: &mut Vec<u8>, side: &CompBucketSide) {
    put_u32(out, side.len() as u32);
    for (&idx, &(val, corr)) in side {
        put_i64(out, idx);
        put_f64(out, val);
        put_f64(out, corr);
    }
}

fn encode_step_state(out: &mut Vec<u8>, state: &PartialStepState) {
    match state {
        PartialStepState::Count(n) => {
            out.push(STATE_COUNT);
            put_u64(out, *n);
        }
        PartialStepState::GroupPresent => {
            out.push(STATE_GROUP_PRESENT);
        }
        PartialStepState::Extrema(v) => {
            out.push(STATE_EXTREMA);
            put_f64(out, *v);
        }
        PartialStepState::FloatAgg(fp) => {
            out.push(STATE_FLOAT_AGG);
            put_u64(out, fp.count);
            put_f64(out, fp.sum);
            put_f64(out, fp.correction);
            put_f64(out, fp.mean);
            put_f64(out, fp.mean_c);
            out.push(fp.flags);
        }
        PartialStepState::HistAgg(hp) => {
            out.push(STATE_HIST_AGG);
            put_u64(out, hp.sample_count);
            put_i32(out, hp.schema);
            put_f64(out, hp.zero_threshold);
            put_f64(out, hp.zero);
            put_f64(out, hp.zero_c);
            put_f64(out, hp.count);
            put_f64(out, hp.count_c);
            put_f64(out, hp.sum);
            put_f64(out, hp.sum_c);
            out.push(hp.hint as u8);
            put_u32(out, hp.bounds.len() as u32);
            for &b in &hp.bounds {
                put_f64(out, b);
            }
            encode_bucket_side(out, &hp.positive);
            encode_bucket_side(out, &hp.negative);
            match &hp.mean_fallback {
                None => out.push(0),
                Some(m) => {
                    out.push(1);
                    put_f64(out, m.zero);
                    put_f64(out, m.zero_c);
                    put_f64(out, m.count);
                    put_f64(out, m.count_c);
                    put_f64(out, m.sum);
                    put_f64(out, m.sum_c);
                    encode_bucket_side(out, &m.positive);
                    encode_bucket_side(out, &m.negative);
                }
            }
        }
        PartialStepState::Conflict => {
            out.push(STATE_CONFLICT);
        }
        PartialStepState::Ranked(cands) => {
            out.push(STATE_RANKED);
            put_u32(out, cands.len() as u32);
            for cand in cands {
                put_f64(out, cand.value);
                put_label_pairs(out, &cand.labels);
            }
        }
    }
}

fn read_validated_bucket_side(
    r: &mut Reader<'_>,
    custom: bool,
    is_negative: bool,
    custom_bounds_len: usize,
) -> Result<CompBucketSide, PushdownError> {
    let len = r.bounded_len(24)?;
    if custom && is_negative && len > 0 {
        return Err(PushdownError::Codec(
            "custom histogram cannot contain negative buckets".into(),
        ));
    }
    let mut side = CompBucketSide::new();
    let mut prev_idx: Option<i64> = None;
    for _ in 0..len {
        let idx = r.i64()?;
        if idx == i64::MIN {
            return Err(PushdownError::Codec(
                "invalid histogram bucket index i64::MIN".into(),
            ));
        }
        if let Some(prev) = prev_idx {
            if idx <= prev {
                return Err(PushdownError::Codec(format!(
                    "non-increasing histogram bucket index {idx} after {prev}"
                )));
            }
        }
        if custom && (idx < 0 || (idx as usize) > custom_bounds_len) {
            return Err(PushdownError::Codec(format!(
                "custom histogram bucket index {idx} outside bounds 0..={custom_bounds_len}"
            )));
        }
        prev_idx = Some(idx);
        let val = r.f64()?;
        let corr = r.f64()?;
        side.insert(idx, (val, corr));
    }
    Ok(side)
}

fn decode_step_state(
    r: &mut Reader<'_>,
    agg_op: PartialAggOp,
    sym_limit: u32,
    symbols: &[String],
    tracker: &mut DecodeBudgetTracker<'_>,
) -> Result<PartialStepState, PushdownError> {
    match r.u8()? {
        STATE_COUNT => {
            if agg_op != PartialAggOp::Count {
                return Err(PushdownError::Codec(
                    "STATE_COUNT invalid for non-count aggregation".into(),
                ));
            }
            let n = r.u64()?;
            if n == 0 {
                return Err(PushdownError::Codec("STATE_COUNT cannot be zero".into()));
            }
            Ok(PartialStepState::Count(n))
        }
        STATE_GROUP_PRESENT => {
            if agg_op != PartialAggOp::Group {
                return Err(PushdownError::Codec(
                    "STATE_GROUP_PRESENT invalid for non-group aggregation".into(),
                ));
            }
            Ok(PartialStepState::GroupPresent)
        }
        STATE_EXTREMA => {
            if !matches!(agg_op, PartialAggOp::Min | PartialAggOp::Max) {
                return Err(PushdownError::Codec(
                    "STATE_EXTREMA invalid for non-min/max aggregation".into(),
                ));
            }
            Ok(PartialStepState::Extrema(r.f64()?))
        }
        STATE_FLOAT_AGG => {
            if !matches!(agg_op, PartialAggOp::Sum | PartialAggOp::Avg) {
                return Err(PushdownError::Codec(
                    "STATE_FLOAT_AGG invalid for non-sum/avg aggregation".into(),
                ));
            }
            let count = r.u64()?;
            if count == 0 {
                return Err(PushdownError::Codec(
                    "STATE_FLOAT_AGG count cannot be zero".into(),
                ));
            }
            let sum = r.f64()?;
            let correction = r.f64()?;
            let mean = r.f64()?;
            let mean_c = r.f64()?;
            let flags = r.u8()?;
            if (flags & !VALID_FLOAT_FLAGS_MASK) != 0 {
                return Err(PushdownError::Codec(format!(
                    "invalid FloatPartial flags {flags:#x}"
                )));
            }
            Ok(PartialStepState::FloatAgg(FloatPartial {
                count,
                sum,
                correction,
                mean,
                mean_c,
                flags,
            }))
        }
        STATE_HIST_AGG => {
            if !matches!(agg_op, PartialAggOp::Sum | PartialAggOp::Avg) {
                return Err(PushdownError::Codec(
                    "STATE_HIST_AGG invalid for non-sum/avg aggregation".into(),
                ));
            }
            let sample_count = r.u64()?;
            if sample_count == 0 {
                return Err(PushdownError::Codec(
                    "histogram sample_count must be >= 1".into(),
                ));
            }
            let schema = r.i32()?;
            let custom = schema == CUSTOM_BUCKETS_SCHEMA;
            if !custom && !(-4..=52).contains(&schema) {
                return Err(PushdownError::Codec(format!(
                    "invalid histogram schema {schema}"
                )));
            }
            let zero_threshold = r.f64()?;
            let zero = r.f64()?;
            let zero_c = r.f64()?;
            let count = r.f64()?;
            let count_c = r.f64()?;
            let sum = r.f64()?;
            let sum_c = r.f64()?;
            let hint = match r.u8()? {
                0 => ResetHint::Unknown,
                1 => ResetHint::Yes,
                2 => ResetHint::No,
                3 => ResetHint::Gauge,
                other => {
                    return Err(PushdownError::Codec(format!(
                        "unknown histogram ResetHint {other}"
                    )))
                }
            };
            let bounds_len = r.bounded_len(8)?;
            if !custom && bounds_len > 0 {
                return Err(PushdownError::Codec(
                    "exponential histogram cannot carry custom bounds".into(),
                ));
            }
            if custom {
                if zero_threshold.is_nan() || zero_threshold != 0.0 || zero != 0.0 || zero_c != 0.0
                {
                    return Err(PushdownError::Codec(
                        "custom histogram must have zero_threshold == 0 and zero_count == 0".into(),
                    ));
                }
            } else if zero_threshold.is_nan() || zero_threshold < 0.0 {
                return Err(PushdownError::Codec(format!(
                    "invalid exponential histogram zero_threshold {zero_threshold}"
                )));
            }

            let mut bounds = Vec::with_capacity(bounds_len);
            for _ in 0..bounds_len {
                let b = r.f64()?;
                if !b.is_finite() {
                    return Err(PushdownError::Codec(
                        "non-finite custom histogram bound".into(),
                    ));
                }
                if let Some(&prev) = bounds.last() {
                    if b <= prev {
                        return Err(PushdownError::Codec(
                            "non-increasing custom histogram bounds".into(),
                        ));
                    }
                }
                bounds.push(b);
            }

            let positive = read_validated_bucket_side(r, custom, false, bounds.len())?;
            let negative = read_validated_bucket_side(r, custom, true, bounds.len())?;

            let mean_fallback = match r.u8()? {
                0 => None,
                1 => {
                    let m_zero = r.f64()?;
                    let m_zero_c = r.f64()?;
                    if custom && (m_zero != 0.0 || m_zero_c != 0.0) {
                        return Err(PushdownError::Codec(
                            "custom histogram mean_fallback must have zero == 0".into(),
                        ));
                    }
                    let m_count = r.f64()?;
                    let m_count_c = r.f64()?;
                    let m_sum = r.f64()?;
                    let m_sum_c = r.f64()?;
                    let m_pos = read_validated_bucket_side(r, custom, false, bounds.len())?;
                    let m_neg = read_validated_bucket_side(r, custom, true, bounds.len())?;
                    Some(Box::new(HistogramMeanState {
                        zero: m_zero,
                        zero_c: m_zero_c,
                        count: m_count,
                        count_c: m_count_c,
                        sum: m_sum,
                        sum_c: m_sum_c,
                        positive: m_pos,
                        negative: m_neg,
                    }))
                }
                other => {
                    return Err(PushdownError::Codec(format!(
                        "invalid histogram mean_fallback flag {other}"
                    )))
                }
            };

            let mut hp = HistogramPartial {
                sample_count,
                schema,
                zero_threshold,
                zero,
                zero_c,
                count,
                count_c,
                sum,
                sum_c,
                hint,
                bounds,
                positive,
                negative,
                mean_fallback,
                tracked_bytes: 0,
            };
            let tracked_bytes = hp.estimated_bytes();
            tracker.charge(tracked_bytes)?;
            hp.tracked_bytes = tracked_bytes;
            Ok(PartialStepState::HistAgg(Box::new(hp)))
        }
        STATE_CONFLICT => {
            if !matches!(agg_op, PartialAggOp::Sum | PartialAggOp::Avg) {
                return Err(PushdownError::Codec(
                    "STATE_CONFLICT invalid for non-sum/avg aggregation".into(),
                ));
            }
            Ok(PartialStepState::Conflict)
        }
        STATE_RANKED => {
            let max_k = match agg_op {
                PartialAggOp::TopK(k) | PartialAggOp::BottomK(k) => k,
                _ => {
                    return Err(PushdownError::Codec(
                        "STATE_RANKED invalid for non-topk/bottomk aggregation".into(),
                    ))
                }
            };
            let count = r.bounded_len(12)?;
            if count == 0 || count > max_k {
                return Err(PushdownError::Codec(format!(
                    "STATE_RANKED candidate count {count} outside 1..={max_k}"
                )));
            }
            tracker.charge(count.saturating_mul(std::mem::size_of::<ExportedRankedCandidate>()))?;
            let mut cands = Vec::with_capacity(count);
            for _ in 0..count {
                let value = r.f64()?;
                let labels = read_label_pairs(r, sym_limit, symbols, tracker)?;
                cands.push(ExportedRankedCandidate { value, labels });
            }
            Ok(PartialStepState::Ranked(cands))
        }
        other => Err(PushdownError::Codec(format!(
            "unknown PartialStepState tag {other}"
        ))),
    }
}

fn put_label_pairs(out: &mut Vec<u8>, pairs: &[(u32, u32)]) {
    put_u32(out, pairs.len() as u32);
    for &(k, v) in pairs {
        put_u32(out, k);
        put_u32(out, v);
    }
}

fn read_label_pairs(
    r: &mut Reader<'_>,
    sym_limit: u32,
    symbols: &[String],
    tracker: &mut DecodeBudgetTracker<'_>,
) -> Result<Vec<(u32, u32)>, PushdownError> {
    let count = r.bounded_len(8)?;
    tracker.charge(count.saturating_mul(std::mem::size_of::<(u32, u32)>()))?;
    let mut pairs = Vec::with_capacity(count);
    let mut prev_name: Option<&[u8]> = None;
    for _ in 0..count {
        let k = r.u32()?;
        let v = r.u32()?;
        if k >= sym_limit || v >= sym_limit {
            return Err(PushdownError::Codec(format!(
                "exported symbol index ({k}, {v}) out of bounds {sym_limit}"
            )));
        }
        let name_bytes = symbols[k as usize].as_bytes();
        if let Some(prev) = prev_name {
            if name_bytes <= prev {
                return Err(PushdownError::Codec(
                    "non-increasing or duplicate label name in exported label pairs".into(),
                ));
            }
        }
        prev_name = Some(name_bytes);
        pairs.push((k, v));
    }
    Ok(pairs)
}

#[inline]
fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}

#[inline]
fn put_f64(out: &mut Vec<u8>, v: f64) {
    out.extend_from_slice(&v.to_le_bytes());
}

struct Reader<'a> {
    b: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn header(&mut self) -> Result<(PartialAggOp, u32, bool), PushdownError> {
        let magic = self.take(4)?;
        if magic != WIRE_MAGIC {
            return Err(PushdownError::Codec("bad magic header".into()));
        }
        let version = self.u8()?;
        if version != WIRE_VERSION {
            return Err(PushdownError::Codec(format!(
                "unsupported wire version {version}"
            )));
        }
        let agg_tag = self.u8()?;
        let k = self.u32()?;
        let agg_op = PartialAggOp::from_wire(agg_tag, k)
            .ok_or_else(|| PushdownError::Codec("invalid PartialAggOp tag or k".into()))?;
        let effective_steps = self.u32()?;
        let step_invariant = match self.u8()? {
            0 => false,
            1 => true,
            other => {
                return Err(PushdownError::Codec(format!(
                    "invalid step_invariant flag {other}"
                )))
            }
        };
        if step_invariant && effective_steps > 1 {
            return Err(PushdownError::Codec(
                "step_invariant batch cannot declare effective_steps > 1".into(),
            ));
        }

        Ok((agg_op, effective_steps, step_invariant))
    }

    fn symbol(&mut self) -> Result<&'a str, PushdownError> {
        let len = self.u32()? as usize;
        std::str::from_utf8(self.take(len)?)
            .map_err(|_| PushdownError::Codec("non-UTF-8 exported symbol".into()))
    }

    fn remaining(&self) -> usize {
        self.b.len().saturating_sub(self.pos)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], PushdownError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| PushdownError::Codec("length overflow".into()))?;
        let slice = self
            .b
            .get(self.pos..end)
            .ok_or_else(|| PushdownError::Codec("unexpected EOF".into()))?;
        self.pos = end;
        Ok(slice)
    }

    fn bounded_len(&mut self, min_elem_wire_bytes: usize) -> Result<usize, PushdownError> {
        let n = self.u32()? as usize;
        let max_possible = self.remaining() / min_elem_wire_bytes.max(1);
        if n > max_possible {
            return Err(PushdownError::Codec(format!(
                "declared element count {n} exceeds remaining payload capacity {max_possible}"
            )));
        }
        Ok(n)
    }

    fn u8(&mut self) -> Result<u8, PushdownError> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, PushdownError> {
        let s = self.take(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn i32(&mut self) -> Result<i32, PushdownError> {
        let s = self.take(4)?;
        Ok(i32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn u64(&mut self) -> Result<u64, PushdownError> {
        let s = self.take(8)?;
        Ok(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn i64(&mut self) -> Result<i64, PushdownError> {
        let s = self.take(8)?;
        Ok(i64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }

    fn f64(&mut self) -> Result<f64, PushdownError> {
        let s = self.take(8)?;
        Ok(f64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        ]))
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Node-coalesced Remote Write batch splitter (`D6`, `D12`) and `D7`/`M4` fail-closed query
//! fanout & PromQL partial-aggregation pushdown planner.

use crate::auth::{AuthorizedReadContext, DiagnosticFilter};
use crate::error::{Result, RouterError};
use crate::quota::QueryMemoryTracker;
use crate::topology::{RoutingTableSnapshot, ScopePlacement};
use hashbrown::HashMap;
use hourwing_remote::histogram::HistogramCounts;
use hourwing_remote::{for_each_series, v2, Histogram, Label, SampleValue, SeriesBuf};
use hourwing_tablet_contract::{
    encode_canonical_label_bytes, protocol_digest, validate_canonical_labels, CanonicalLabel,
    CoverageCheck, CoverageGap, Epoch, GapDisposition, NodeId, ReadWatermark, ScopeGroupId,
    ScopeId, SlotId, SubBatchId, TabletId, TabletSeq, TimeRange,
};
use std::collections::BTreeMap;
use std::sync::Arc;

// ===========================================================================
// 1. Canonical Labels & Write Batch Splitting + Node Coalescing (D6, D12)
// ===========================================================================

/// Maximum allowed non-empty canonical labels per series (aligned with `hourwing_tablet_contract::SeriesDef`, RTR-NOTE-1).
pub const MAX_CANONICAL_LABELS_PER_SERIES: usize = 512;

/// Canonicalizes raw `(name, value)` byte pairs into strictly sorted, unique UTF-8 [`CanonicalLabel`]s:
/// - Validates UTF-8 on every label name and value;
/// - Rejects empty label names;
/// - Rejects duplicate label names BEFORE eliding empty values (so `[("env","prod"),("env","")]` returns `400`, RTR-NOTE-1);
/// - Drops empty label values and enforces `<= 512` non-empty canonical labels (`MAX_CANONICAL_LABELS_PER_SERIES`, RTR-NOTE-1);
/// - Requires a non-empty `__name__` metric name label.
pub fn canonicalize_labels<I, N, V>(raw_labels: I) -> Result<Vec<CanonicalLabel>>
where
    I: IntoIterator<Item = (N, V)>,
    N: AsRef<[u8]>,
    V: AsRef<[u8]>,
{
    let items: Vec<(N, V)> = raw_labels.into_iter().collect();
    let mut borrowed: Vec<(&str, &str)> = Vec::with_capacity(items.len());
    for (n_ref, v_ref) in &items {
        let name = std::str::from_utf8(n_ref.as_ref()).map_err(|_| RouterError::InvalidLabels {
            reason: "label name is not valid UTF-8",
        })?;
        let value =
            std::str::from_utf8(v_ref.as_ref()).map_err(|_| RouterError::InvalidLabels {
                reason: "label value is not valid UTF-8",
            })?;
        if name.is_empty() {
            return Err(RouterError::InvalidLabels {
                reason: "label name must not be empty",
            });
        }
        borrowed.push((name, value));
    }

    // RTR-NOTE-1: sort and detect ANY duplicate label names BEFORE dropping empty values.
    borrowed.sort_unstable_by(|a, b| a.0.cmp(b.0));
    for w in borrowed.windows(2) {
        if w[0].0 == w[1].0 {
            return Err(RouterError::InvalidLabels {
                reason: "duplicate label name in series",
            });
        }
    }

    let mut pairs: Vec<CanonicalLabel> = Vec::with_capacity(borrowed.len());
    for (name, value) in borrowed {
        if value.is_empty() {
            continue;
        }
        if pairs.len() >= MAX_CANONICAL_LABELS_PER_SERIES {
            return Err(RouterError::InvalidLabels {
                reason: "series exceeds maximum of 512 non-empty canonical labels",
            });
        }
        pairs.push(CanonicalLabel {
            name: name.to_owned(),
            value: value.to_owned(),
        });
    }

    if pairs
        .binary_search_by(|l| l.name.as_str().cmp("__name__"))
        .is_err()
    {
        return Err(RouterError::InvalidLabels {
            reason: "series is missing required non-empty '__name__' label",
        });
    }
    validate_canonical_labels(&pairs)?;
    Ok(pairs)
}

/// Canonicalizes borrowed [`hourwing_remote::Label`] slices directly.
#[inline]
pub fn canonicalize_remote_labels(labels: &[Label<'_>]) -> Result<Vec<CanonicalLabel>> {
    canonicalize_labels(labels.iter().map(|l| (l.name, l.value)))
}

/// One typed sample (float or native histogram) inside an incoming Remote Write series.
#[derive(Clone, Debug, PartialEq)]
pub struct IncomingSample {
    pub timestamp_ms: i64,
    pub start_timestamp_ms: i64,
    pub value: SampleValue,
}

impl IncomingSample {
    #[inline]
    pub const fn float(timestamp_ms: i64, value: f64) -> Self {
        Self {
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(value),
        }
    }

    #[inline]
    pub fn histogram(timestamp_ms: i64, histogram: Histogram) -> Self {
        Self {
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Histogram(Arc::new(histogram)),
        }
    }
}

/// Pre-decoded Remote Write series accepted by [`plan_decoded_write_batch`].
#[derive(Clone, Debug, PartialEq)]
pub struct IncomingWriteSeries {
    pub raw_labels: Vec<(Vec<u8>, Vec<u8>)>,
    pub samples: Vec<IncomingSample>,
}

/// Canonicalized series and its routed samples inside a [`PlannedTabletSubBatch`].
#[derive(Clone, Debug, PartialEq)]
pub struct RoutedSeriesSamples {
    pub slot: SlotId,
    pub canonical_labels: Vec<CanonicalLabel>,
    pub samples: Vec<IncomingSample>,
}

/// Per-tablet sub-batch carrying a `PROTOCOL_DOMAIN`-derived [`SubBatchId`] and full-field `payload_sha256` (D6).
#[derive(Clone, Debug, PartialEq)]
pub struct PlannedTabletSubBatch {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub epoch: Epoch,
    pub primary_node: NodeId,
    pub secondary_node: Option<NodeId>,
    pub scope_id: ScopeId,
    pub sub_batch_id: SubBatchId,
    pub payload_sha256: [u8; 32],
    pub series: Vec<RoutedSeriesSamples>,
}

impl PlannedTabletSubBatch {
    #[inline]
    pub fn sample_count(&self) -> usize {
        self.series.iter().map(|s| s.samples.len()).sum()
    }
}

/// Single node-coalesced RPC plan bundling ALL [`PlannedTabletSubBatch`]es hosted on `target_node`
/// so a single shared-WAL group commit covers every co-located tablet (D12 / H3).
#[derive(Clone, Debug, PartialEq)]
pub struct NodeWriteRpcPlan {
    pub target_node: NodeId,
    pub sub_batches: Vec<PlannedTabletSubBatch>,
}

impl NodeWriteRpcPlan {
    #[inline]
    pub fn total_samples(&self) -> usize {
        self.sub_batches
            .iter()
            .map(PlannedTabletSubBatch::sample_count)
            .sum()
    }
}

/// Complete stateless router write execution plan for one Remote Write request.
#[derive(Clone, Debug, PartialEq)]
pub struct WriteExecutionPlan {
    pub catalog_version: u64,
    pub scope_id: ScopeId,
    pub request_sha256: [u8; 32],
    pub total_series: usize,
    pub total_samples: usize,
    pub total_tablet_sub_batches: usize,
    /// Coalesced 1-RPC-per-primary-node execution plans (`node_plans.len() <= distinct primary NodeIds`).
    pub node_plans: Vec<NodeWriteRpcPlan>,
}

fn append_sample_digest_bytes(buf: &mut Vec<u8>, sample: &IncomingSample) {
    buf.extend_from_slice(&sample.timestamp_ms.to_le_bytes());
    buf.extend_from_slice(&sample.start_timestamp_ms.to_le_bytes());
    match &sample.value {
        SampleValue::Float(v) => {
            buf.push(0u8);
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        SampleValue::Histogram(h) => {
            buf.push(1u8);
            buf.extend_from_slice(&h.schema.to_le_bytes());
            buf.extend_from_slice(&h.zero_threshold.to_bits().to_le_bytes());
            buf.extend_from_slice(&h.sum.to_bits().to_le_bytes());
            buf.push(h.reset_hint as u8);
            buf.extend_from_slice(&(h.positive_spans.len() as u64).to_le_bytes());
            for sp in &h.positive_spans {
                buf.extend_from_slice(&sp.offset.to_le_bytes());
                buf.extend_from_slice(&sp.length.to_le_bytes());
            }
            buf.extend_from_slice(&(h.negative_spans.len() as u64).to_le_bytes());
            for sp in &h.negative_spans {
                buf.extend_from_slice(&sp.offset.to_le_bytes());
                buf.extend_from_slice(&sp.length.to_le_bytes());
            }
            buf.extend_from_slice(&(h.custom_values.len() as u64).to_le_bytes());
            for &cv in &h.custom_values {
                buf.extend_from_slice(&cv.to_bits().to_le_bytes());
            }
            match &h.counts {
                HistogramCounts::Integer {
                    count,
                    zero_count,
                    positive_deltas,
                    negative_deltas,
                } => {
                    buf.push(0u8);
                    buf.extend_from_slice(&count.to_le_bytes());
                    buf.extend_from_slice(&zero_count.to_le_bytes());
                    buf.extend_from_slice(&(positive_deltas.len() as u64).to_le_bytes());
                    for &d in positive_deltas {
                        buf.extend_from_slice(&d.to_le_bytes());
                    }
                    buf.extend_from_slice(&(negative_deltas.len() as u64).to_le_bytes());
                    for &d in negative_deltas {
                        buf.extend_from_slice(&d.to_le_bytes());
                    }
                }
                HistogramCounts::Float {
                    count,
                    zero_count,
                    positive_counts,
                    negative_counts,
                } => {
                    buf.push(1u8);
                    buf.extend_from_slice(&count.to_bits().to_le_bytes());
                    buf.extend_from_slice(&zero_count.to_bits().to_le_bytes());
                    buf.extend_from_slice(&(positive_counts.len() as u64).to_le_bytes());
                    for &c in positive_counts {
                        buf.extend_from_slice(&c.to_bits().to_le_bytes());
                    }
                    buf.extend_from_slice(&(negative_counts.len() as u64).to_le_bytes());
                    for &c in negative_counts {
                        buf.extend_from_slice(&c.to_bits().to_le_bytes());
                    }
                }
            }
        }
    }
}

fn compute_sub_batch_payload_digest(
    scope_id: ScopeId,
    scope_group: ScopeGroupId,
    tablet_id: TabletId,
    series: &[RoutedSeriesSamples],
) -> [u8; 32] {
    let mut buf = Vec::with_capacity(64 + series.len() * 48);
    buf.extend_from_slice(&scope_id.0.to_le_bytes());
    buf.extend_from_slice(&scope_group.0.to_le_bytes());
    buf.extend_from_slice(&tablet_id.0.to_le_bytes());
    buf.extend_from_slice(&(series.len() as u64).to_le_bytes());
    for s in series {
        buf.extend_from_slice(&s.slot.0.to_le_bytes());
        buf.extend_from_slice(&(s.canonical_labels.len() as u32).to_le_bytes());
        for lbl in &s.canonical_labels {
            buf.extend_from_slice(&(lbl.name.len() as u32).to_le_bytes());
            buf.extend_from_slice(lbl.name.as_bytes());
            buf.extend_from_slice(&(lbl.value.len() as u32).to_le_bytes());
            buf.extend_from_slice(lbl.value.as_bytes());
        }
        buf.extend_from_slice(&(s.samples.len() as u64).to_le_bytes());
        for smp in &s.samples {
            append_sample_digest_bytes(&mut buf, smp);
        }
    }
    protocol_digest(b"router-tablet-sub-batch-v1", &buf)
}

#[derive(Default)]
struct StagedTabletAccumulator {
    epoch: Epoch,
    primary_node: NodeId,
    secondary_node: Option<NodeId>,
    by_series_idx: HashMap<(SlotId, Vec<CanonicalLabel>), usize>,
    series: Vec<RoutedSeriesSamples>,
}

impl StagedTabletAccumulator {
    fn append_samples(
        &mut self,
        slot: SlotId,
        canonical_labels: Vec<CanonicalLabel>,
        samples: impl IntoIterator<Item = IncomingSample>,
    ) {
        let key = (slot, canonical_labels);
        if let Some(&idx) = self.by_series_idx.get(&key) {
            self.series[idx].samples.extend(samples);
        } else {
            let idx = self.series.len();
            let collected: Vec<IncomingSample> = samples.into_iter().collect();
            if collected.is_empty() {
                return;
            }
            self.series.push(RoutedSeriesSamples {
                slot: key.0,
                canonical_labels: key.1.clone(),
                samples: collected,
            });
            self.by_series_idx.insert(key, idx);
        }
    }
}

struct WriteAccumulator<'a> {
    scope_id: ScopeId,
    is_platform_admin: bool,
    placement: ScopePlacement,
    snapshot: &'a RoutingTableSnapshot,
    by_tablet: BTreeMap<(ScopeGroupId, TabletId), StagedTabletAccumulator>,
    total_samples: usize,
}

impl<'a> WriteAccumulator<'a> {
    fn new(
        scope_id: ScopeId,
        is_platform_admin: bool,
        snapshot: &'a RoutingTableSnapshot,
    ) -> Result<Self> {
        let placement = snapshot.scope_placement(scope_id)?;
        Ok(Self {
            scope_id,
            is_platform_admin,
            placement,
            snapshot,
            by_tablet: BTreeMap::new(),
            total_samples: 0,
        })
    }

    fn stage_series(
        &mut self,
        canonical_labels: Vec<CanonicalLabel>,
        samples: Vec<IncomingSample>,
        fallback_now_ms: i64,
    ) -> Result<()> {
        if samples.is_empty() {
            return Ok(());
        }
        let label_bytes = encode_canonical_label_bytes(&canonical_labels);

        // Fast path: unless `Promoted` AND samples straddle `switch_ts_ms`, route the entire series in one hash!
        let straddles_switch = match self.placement {
            ScopePlacement::Promoted(p) => {
                let has_before = samples.iter().any(|s| s.timestamp_ms < p.switch_ts_ms);
                let has_after = samples.iter().any(|s| s.timestamp_ms >= p.switch_ts_ms);
                has_before && has_after
            }
            _ => false,
        };

        if !straddles_switch {
            let rep_ts = samples.first().map_or(fallback_now_ms, |s| s.timestamp_ms);
            let target = self
                .snapshot
                .route_write_target(self.scope_id, &label_bytes, rep_ts)?;
            if !target.tablet.primary.healthy {
                return Err(RouterError::primary_unavailable(
                    self.is_platform_admin,
                    std::slice::from_ref(&self.scope_id),
                    target.scope_group,
                    target.tablet.tablet_id,
                    target.tablet.primary.node_id,
                ));
            }
            self.total_samples += samples.len();
            let acc = self
                .by_tablet
                .entry((target.scope_group, target.tablet.tablet_id))
                .or_insert_with(|| StagedTabletAccumulator {
                    epoch: target.tablet.epoch,
                    primary_node: target.tablet.primary.node_id,
                    secondary_node: target.tablet.secondary.as_ref().map(|s| s.node_id),
                    by_series_idx: HashMap::new(),
                    series: Vec::new(),
                });
            acc.append_samples(target.slot, canonical_labels, samples);
            return Ok(());
        }

        // Straddling `Promoted` batch: partition `< switch_ts_ms` to old `SHARED` and `>= switch_ts_ms` to `new_group`.
        let ScopePlacement::Promoted(p) = self.placement else {
            return Ok(());
        };
        let (before, after): (Vec<IncomingSample>, Vec<IncomingSample>) = samples
            .into_iter()
            .partition(|s| s.timestamp_ms < p.switch_ts_ms);

        for (ts_probe, part_samples) in [
            (p.switch_ts_ms.saturating_sub(1), before),
            (p.switch_ts_ms, after),
        ] {
            if part_samples.is_empty() {
                continue;
            }
            let target = self
                .snapshot
                .route_write_target(self.scope_id, &label_bytes, ts_probe)?;
            if !target.tablet.primary.healthy {
                return Err(RouterError::primary_unavailable(
                    self.is_platform_admin,
                    std::slice::from_ref(&self.scope_id),
                    target.scope_group,
                    target.tablet.tablet_id,
                    target.tablet.primary.node_id,
                ));
            }
            self.total_samples += part_samples.len();
            let acc = self
                .by_tablet
                .entry((target.scope_group, target.tablet.tablet_id))
                .or_insert_with(|| StagedTabletAccumulator {
                    epoch: target.tablet.epoch,
                    primary_node: target.tablet.primary.node_id,
                    secondary_node: target.tablet.secondary.as_ref().map(|s| s.node_id),
                    by_series_idx: HashMap::new(),
                    series: Vec::new(),
                });
            acc.append_samples(target.slot, canonical_labels.clone(), part_samples);
        }
        Ok(())
    }

    fn finish(self, request_sha256: [u8; 32]) -> WriteExecutionPlan {
        let mut by_node: BTreeMap<NodeId, Vec<PlannedTabletSubBatch>> = BTreeMap::new();
        let mut total_series = 0usize;
        let mut total_tablet_sub_batches = 0usize;

        for ((scope_group, tablet_id), mut acc) in self.by_tablet {
            if acc.series.is_empty() {
                continue;
            }
            // Deterministic canonical series order inside each tablet sub-batch while preserving intra-series sample order.
            acc.series.sort_unstable_by(|a, b| {
                a.slot
                    .cmp(&b.slot)
                    .then_with(|| a.canonical_labels.cmp(&b.canonical_labels))
            });
            total_series += acc.series.len();
            total_tablet_sub_batches += 1;

            let sub_batch_id = SubBatchId::derive(&request_sha256, scope_group, tablet_id);
            let payload_sha256 = compute_sub_batch_payload_digest(
                self.scope_id,
                scope_group,
                tablet_id,
                &acc.series,
            );

            by_node
                .entry(acc.primary_node)
                .or_default()
                .push(PlannedTabletSubBatch {
                    scope_group,
                    tablet_id,
                    epoch: acc.epoch,
                    primary_node: acc.primary_node,
                    secondary_node: acc.secondary_node,
                    scope_id: self.scope_id,
                    sub_batch_id,
                    payload_sha256,
                    series: acc.series,
                });
        }

        let node_plans = by_node
            .into_iter()
            .map(|(target_node, sub_batches)| NodeWriteRpcPlan {
                target_node,
                sub_batches,
            })
            .collect();

        WriteExecutionPlan {
            catalog_version: self.snapshot.catalog_version(),
            scope_id: self.scope_id,
            request_sha256,
            total_series,
            total_samples: self.total_samples,
            total_tablet_sub_batches,
            node_plans,
        }
    }
}

/// Splits a pre-decoded Remote Write batch (float + native histogram samples) into per-tablet
/// sub-batches with `PROTOCOL_DOMAIN` [`SubBatchId`]s, and coalesces co-located tablets per primary [`NodeId`] (`D6`, `D12`).
pub fn plan_decoded_write_batch(
    scope_id: ScopeId,
    request_sha256: [u8; 32],
    batch: &[IncomingWriteSeries],
    router_now_ms: i64,
    snapshot: &RoutingTableSnapshot,
) -> Result<WriteExecutionPlan> {
    let mut acc = WriteAccumulator::new(scope_id, false, snapshot)?;
    for series in batch {
        let canonical = canonicalize_labels(
            series
                .raw_labels
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice())),
        )?;
        acc.stage_series(canonical, series.samples.clone(), router_now_ms)?;
    }
    Ok(acc.finish(request_sha256))
}

/// Decodes a decompressed Prometheus Remote Write 1.0 protobuf payload (both float samples and native histograms)
/// and produces a node-coalesced [`WriteExecutionPlan`].
pub fn plan_rw1_write_request(
    scope_id: ScopeId,
    decompressed_pb: &[u8],
    router_now_ms: i64,
    snapshot: &RoutingTableSnapshot,
) -> Result<WriteExecutionPlan> {
    plan_rw1_write_request_with_privilege(scope_id, false, decompressed_pb, router_now_ms, snapshot)
}

pub(crate) fn plan_rw1_write_request_with_privilege(
    scope_id: ScopeId,
    is_platform_admin: bool,
    decompressed_pb: &[u8],
    router_now_ms: i64,
    snapshot: &RoutingTableSnapshot,
) -> Result<WriteExecutionPlan> {
    let request_sha256 = protocol_digest(b"remote-write-request-v1", decompressed_pb);
    let mut acc = WriteAccumulator::new(scope_id, is_platform_admin, snapshot)?;
    let mut scratch = SeriesBuf::default();
    let mut stage_err: Option<RouterError> = None;

    let decode_res = for_each_series(decompressed_pb, &mut scratch, |s| {
        let canonical = match canonicalize_remote_labels(&s.labels) {
            Ok(c) => c,
            Err(e) => {
                stage_err = Some(e);
                return Err(hourwing_remote::ProtoError("invalid series labels"));
            }
        };
        let mut samples = Vec::with_capacity(s.samples.len() + s.histograms.len());
        for smp in &s.samples {
            samples.push(IncomingSample::float(smp.timestamp, smp.value));
        }
        for (ts, hist) in &s.histograms {
            samples.push(IncomingSample::histogram(*ts, hist.clone()));
        }
        if let Err(e) = acc.stage_series(canonical, samples, router_now_ms) {
            stage_err = Some(e);
            return Err(hourwing_remote::ProtoError("series routing failed"));
        }
        Ok(())
    });

    if let Some(err) = stage_err {
        return Err(err);
    }
    decode_res?;
    Ok(acc.finish(request_sha256))
}

/// Decodes a decompressed Prometheus Remote Write 2.0 protobuf payload (symbol table, float samples,
/// native histograms, and `start_timestamps`) and produces a node-coalesced [`WriteExecutionPlan`].
pub fn plan_rw2_write_request(
    scope_id: ScopeId,
    decompressed_pb: &[u8],
    router_now_ms: i64,
    snapshot: &RoutingTableSnapshot,
) -> Result<WriteExecutionPlan> {
    let request_sha256 = protocol_digest(b"remote-write-request-v2", decompressed_pb);
    let mut acc = WriteAccumulator::new(scope_id, false, snapshot)?;
    let mut scratch = SeriesBuf::default();
    let mut stage_err: Option<RouterError> = None;

    let decode_res = v2::visit_series_and_metadata(
        decompressed_pb,
        &mut scratch,
        |s| {
            let canonical = match canonicalize_remote_labels(&s.labels) {
                Ok(c) => c,
                Err(e) => {
                    stage_err = Some(e);
                    return Err(hourwing_remote::ProtoError("invalid RW2 series labels"));
                }
            };
            let mut samples = Vec::with_capacity(s.samples.len() + s.histograms.len());
            if !s.samples.is_empty() {
                for (i, smp) in s.samples.iter().enumerate() {
                    let start_ts = s.start_timestamps.get(i).copied().unwrap_or(0);
                    samples.push(IncomingSample {
                        timestamp_ms: smp.timestamp,
                        start_timestamp_ms: start_ts,
                        value: SampleValue::Float(smp.value),
                    });
                }
            } else {
                for (i, (ts, hist)) in s.histograms.iter().enumerate() {
                    let start_ts = s.start_timestamps.get(i).copied().unwrap_or(0);
                    samples.push(IncomingSample {
                        timestamp_ms: *ts,
                        start_timestamp_ms: start_ts,
                        value: SampleValue::Histogram(Arc::new(hist.clone())),
                    });
                }
            }
            if let Err(e) = acc.stage_series(canonical, samples, router_now_ms) {
                stage_err = Some(e);
                return Err(hourwing_remote::ProtoError("RW2 series routing failed"));
            }
            Ok(())
        },
        None,
    );

    if let Some(err) = stage_err {
        return Err(err);
    }
    decode_res?;
    Ok(acc.finish(request_sha256))
}

// ===========================================================================
// 2. PromQL Pushdown Classifier & D7 / M4 Query Fanout Planner
// ===========================================================================

/// PromQL aggregation operators classified for tablet partial-aggregation pushdown vs. M4 raw fallback.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PromqlAggOp {
    //Associative/commutative partial-aggregation pushdown eligible:
    Sum,
    Count,
    Min,
    Max,
    TopK { k: usize },
    BottomK { k: usize },
    Group,
    NativeHistogramBucketMerge,
    // Non-mergeable / global-distribution operators requiring M4 RawSeriesStreamFallback:
    Quantile,
    CountValues,
    Stddev,
    Stdvar,
    Avg,
    LimitK { k: usize },
    LimitRatio,
}

impl PromqlAggOp {
    /// Parses a PromQL aggregation operator name (case-insensitive) and optional integer parameter `k`.
    pub fn from_name(name: &str, k_param: Option<usize>) -> Option<Self> {
        if name.eq_ignore_ascii_case("sum") {
            Some(Self::Sum)
        } else if name.eq_ignore_ascii_case("count") {
            Some(Self::Count)
        } else if name.eq_ignore_ascii_case("min") {
            Some(Self::Min)
        } else if name.eq_ignore_ascii_case("max") {
            Some(Self::Max)
        } else if name.eq_ignore_ascii_case("topk") {
            Some(Self::TopK {
                k: k_param.unwrap_or(1),
            })
        } else if name.eq_ignore_ascii_case("bottomk") {
            Some(Self::BottomK {
                k: k_param.unwrap_or(1),
            })
        } else if name.eq_ignore_ascii_case("group") {
            Some(Self::Group)
        } else if name.eq_ignore_ascii_case("native_histogram_bucket_merge")
            || name.eq_ignore_ascii_case("histogram_bucket_merge")
        {
            Some(Self::NativeHistogramBucketMerge)
        } else if name.eq_ignore_ascii_case("quantile") {
            Some(Self::Quantile)
        } else if name.eq_ignore_ascii_case("count_values") {
            Some(Self::CountValues)
        } else if name.eq_ignore_ascii_case("stddev") {
            Some(Self::Stddev)
        } else if name.eq_ignore_ascii_case("stdvar") {
            Some(Self::Stdvar)
        } else if name.eq_ignore_ascii_case("avg") {
            Some(Self::Avg)
        } else if name.eq_ignore_ascii_case("limitk") {
            Some(Self::LimitK {
                k: k_param.unwrap_or(1),
            })
        } else if name.eq_ignore_ascii_case("limit_ratio") {
            Some(Self::LimitRatio)
        } else {
            None
        }
    }
}

/// Verified associative partial-aggregation operator pushed down to each target tablet (Spec §6.2 ③, D7).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PartialAggKind {
    Sum,
    Count,
    Min,
    Max,
    TopK { k: usize },
    BottomK { k: usize },
    Group,
    NativeHistogramBucketMerge,
}

/// Grouping modifier (`by (...)` vs `without (...)`) attached to a pushed-down aggregation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupingModifier {
    None,
    By(Vec<String>),
    Without(Vec<String>),
}

/// Non-series-local inner expression category forcing M4 fail-closed fallback (RTR-DEF-3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NonSeriesLocalKind {
    /// Binary vector join / arithmetic (`sum(metric_a / metric_b)`) whose LHS and RHS series may reside on distinct tablets.
    BinaryVectorJoin,
    /// Nested aggregation (`sum(topk(3, x))`, `sum(avg by (az) (x))`, `sum(quantile(0.9, x))`) requiring global inner groups first.
    NestedAggregation,
    /// Label-mutating transform (`label_replace`, `label_join`) altering grouping identity across series.
    LabelRewriteFn,
    /// Existence / synthetic vector generator (`absent`, `absent_over_time`, `vector`) requiring cluster-wide emptiness check.
    SyntheticOrAbsentExpr,
}

/// Structural closure class of the inner operand fed into an outer PromQL aggregation (Review M4 / RTR-DEF-3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum InnerOperandClass {
    /// Pure single-metric vector selector (`sum(http_requests_total)`), preserving 1:1 series-to-tablet locality
    /// within a single non-transitioning scope group.
    PureVectorSelector,
    /// Pure per-series local range/scalar transform over one vector selector (`sum(rate(x[5m]))`, `max(max_over_time(x[1h]))`)
    /// with no label mutation, no cross-series join, and no nested aggregation.
    SeriesLocalRangeFn,
    /// Any inner expression breaking single-series tablet locality or label identity; MUST fail-closed to `RawSeriesStreamFallback`.
    NonSeriesLocalExpr(NonSeriesLocalKind),
}

/// Explicit reason why a PromQL query is routed through M4 [`PushdownPlan::RawSeriesStreamFallback`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FallbackReason {
    /// Non-mergeable aggregation (`quantile`, `count_values`, `stddev`, `stdvar`, etc., Review M4).
    NonMergeableAggregation(PromqlAggOp),
    /// Degenerate `topk(0)` / `bottomk(0)` parameter requiring empty/router semantics.
    ZeroKParameter,
    /// Expression contains an unpushable PromQL subquery (D7).
    UnpushableSubquery,
    /// Inner operand of an aggregation is not series-local (`a / b`, nested agg, `label_replace`, `absent`, RTR-DEF-3).
    NonSeriesLocalInnerExpr(NonSeriesLocalKind),
    /// Raw vector/matrix selector or binary expression without an outer pushable aggregation.
    RawSelectorOrComplexExpr,
    /// Query effective window `[start - lookback, end]` crosses a `T_switch` promotion boundary (`RTR-DEF-1`):
    /// both instant selectors (`sum(x)`) and range functions (`sum(rate(x[5m]))`) MUST stitch raw series by
    /// `(scope_id, canonical_labels)` at the router to prevent double-counting and honor `StaleNaN` tombstones.
    CrossPromotionRangeStitching,
}

/// PromQL execution strategy selected by the router (`D7` & Review `M4`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PushdownPlan {
    /// Tablets stream compact group keys and partial states (`sum`, `count`, `min`, `max`,
    /// `topk`, `bottomk`, `group`, native histogram bucket merge); router merges lightweight states.
    PartialAggPushdown {
        kind: PartialAggKind,
        grouping: GroupingModifier,
        hard_memory_budget_bytes: usize,
    },
    /// Tablets stream matching raw series bounded by `hard_memory_budget_bytes` (`QueryMemoryTracker`),
    /// and the router evaluates the full PromQL operator centrally (Review M4).
    RawSeriesStreamFallback {
        reason: FallbackReason,
        hard_memory_budget_bytes: usize,
    },
}

/// Structural summary of a parsed PromQL query passed to [`classify_promql_pushdown`] and [`plan_query_fanout`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryAstSummary {
    /// Outer aggregation operator, if the root expression is an aggregation.
    pub outer_agg: Option<PromqlAggOp>,
    pub grouping: GroupingModifier,
    /// Closed-world locality classification of the inner operand (RTR-DEF-3).
    pub inner_operand: InnerOperandClass,
    /// `true` if the AST contains a subquery (`expr[range:step]`) that cannot be safely pushed down (D7).
    pub has_unpushable_subquery: bool,
}

impl QueryAstSummary {
    /// Pushdown-candidate outer aggregation over a pure single-series vector selector (`sum(http_requests_total)`).
    pub fn aggregation(op: PromqlAggOp, grouping: GroupingModifier) -> Self {
        Self {
            outer_agg: Some(op),
            grouping,
            inner_operand: InnerOperandClass::PureVectorSelector,
            has_unpushable_subquery: false,
        }
    }

    /// Pushdown-candidate outer aggregation over a per-series local range function (`sum by (ns) (rate(x[5m]))`).
    pub fn aggregation_over_range_fn(op: PromqlAggOp, grouping: GroupingModifier) -> Self {
        Self {
            outer_agg: Some(op),
            grouping,
            inner_operand: InnerOperandClass::SeriesLocalRangeFn,
            has_unpushable_subquery: false,
        }
    }

    /// Outer aggregation wrapping a non-series-local expression (`sum(a / b)`, `sum(topk(3, x))`, `sum(label_replace(...))`, `sum(absent(x))`).
    pub fn aggregation_over_non_local(
        op: PromqlAggOp,
        grouping: GroupingModifier,
        kind: NonSeriesLocalKind,
    ) -> Self {
        Self {
            outer_agg: Some(op),
            grouping,
            inner_operand: InnerOperandClass::NonSeriesLocalExpr(kind),
            has_unpushable_subquery: false,
        }
    }

    /// Convenience constructor for a raw vector/matrix selector without aggregation.
    pub fn raw_selector() -> Self {
        Self {
            outer_agg: None,
            grouping: GroupingModifier::None,
            inner_operand: InnerOperandClass::PureVectorSelector,
            has_unpushable_subquery: false,
        }
    }
}

/// Router-side cross-`T_switch` series stitcher for PromQL instant lookback selection (`(eval_ts_ms - lookback_ms, eval_ts_ms]`, RTR-DEF-1 / RTR-R2-NOTE-1).
///
/// Merges raw samples of the same logical `(scope_id, canonical_labels)` series streamed from old `SHARED`
/// and new dedicated groups, picks the latest sample within the lookback window, and suppresses the series
/// (`None`) if that latest sample is a Prometheus `StaleNaN` marker (`0x7ff0_0000_0000_0002`).
pub fn stitch_cross_switch_instant_sample(
    old_shared_samples: &[(i64, SampleValue)],
    new_dedicated_samples: &[(i64, SampleValue)],
    eval_ts_ms: i64,
    lookback_ms: i64,
) -> Option<SampleValue> {
    if lookback_ms < 0 {
        return None;
    }
    let min_ts_opt = eval_ts_ms.checked_sub(lookback_ms);
    let mut winner: Option<(i64, &SampleValue)> = None;

    // Iterate old `SHARED` first, then `new_dedicated` so on equal timestamps `new_dedicated` wins deterministically.
    // Enforce PromQL's left-open lookback `(eval_ts_ms - lookback_ms, eval_ts_ms]` without `i64::MIN` clamping
    // drops when mathematical `eval_ts_ms - lookback_ms < i64::MIN` (while allowing exact `ts == eval_ts_ms`
    // when `lookback_ms == 0`, RTR-R2-NOTE-1).
    for &(ts, ref val) in old_shared_samples
        .iter()
        .chain(new_dedicated_samples.iter())
    {
        let above_lower = min_ts_opt.is_none_or(|min_ts| ts > min_ts || ts == eval_ts_ms);
        if above_lower && ts <= eval_ts_ms && winner.is_none_or(|(prev_ts, _)| ts >= prev_ts) {
            winner = Some((ts, val));
        }
    }

    let (_, latest_val) = winner?;
    let is_stale = match latest_val {
        SampleValue::Float(v) => v.to_bits() == hourwing_remote::histogram::STALE_NAN_BITS,
        SampleValue::Histogram(h) => h.is_stale(),
    };
    if is_stale {
        None
    } else {
        Some(latest_val.clone())
    }
}

/// Classifies a PromQL query into [`PushdownPlan::PartialAggPushdown`] or M4 [`PushdownPlan::RawSeriesStreamFallback`]
/// with an enforced non-zero `hard_memory_budget_bytes`.
pub fn classify_promql_pushdown(
    ast: &QueryAstSummary,
    crosses_promotion_switch: bool,
    hard_memory_budget_bytes: usize,
) -> Result<PushdownPlan> {
    if hard_memory_budget_bytes == 0 {
        return Err(RouterError::InvalidQueryBudget {
            reason: "PromQL query hard_memory_budget_bytes must be >= 1",
        });
    }
    if ast.has_unpushable_subquery {
        return Ok(PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::UnpushableSubquery,
            hard_memory_budget_bytes,
        });
    }
    // RTR-DEF-1: ANY query whose `[start - lookback, end]` spans `T_switch` MUST fall back to
    // router-side raw series stitching regardless of whether it has an inner range function, preventing
    // double-counting across `SHARED` + dedicated groups and honoring `StaleNaN` tombstones!
    if crosses_promotion_switch {
        return Ok(PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::CrossPromotionRangeStitching,
            hard_memory_budget_bytes,
        });
    }
    // RTR-DEF-3: Non-series-local inner operands (`a / b`, nested aggs, `label_replace`, `absent`)
    // break per-tablet partition independence and MUST fail-closed to `RawSeriesStreamFallback`.
    if let InnerOperandClass::NonSeriesLocalExpr(kind) = ast.inner_operand {
        return Ok(PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::NonSeriesLocalInnerExpr(kind),
            hard_memory_budget_bytes,
        });
    }

    let Some(op) = ast.outer_agg else {
        return Ok(PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::RawSelectorOrComplexExpr,
            hard_memory_budget_bytes,
        });
    };

    let partial_kind = match op {
        PromqlAggOp::Sum => Some(PartialAggKind::Sum),
        PromqlAggOp::Count => Some(PartialAggKind::Count),
        PromqlAggOp::Min => Some(PartialAggKind::Min),
        PromqlAggOp::Max => Some(PartialAggKind::Max),
        PromqlAggOp::TopK { k } => {
            if k == 0 {
                return Ok(PushdownPlan::RawSeriesStreamFallback {
                    reason: FallbackReason::ZeroKParameter,
                    hard_memory_budget_bytes,
                });
            }
            Some(PartialAggKind::TopK { k })
        }
        PromqlAggOp::BottomK { k } => {
            if k == 0 {
                return Ok(PushdownPlan::RawSeriesStreamFallback {
                    reason: FallbackReason::ZeroKParameter,
                    hard_memory_budget_bytes,
                });
            }
            Some(PartialAggKind::BottomK { k })
        }
        PromqlAggOp::Group => Some(PartialAggKind::Group),
        PromqlAggOp::NativeHistogramBucketMerge => Some(PartialAggKind::NativeHistogramBucketMerge),
        PromqlAggOp::Quantile
        | PromqlAggOp::CountValues
        | PromqlAggOp::Stddev
        | PromqlAggOp::Stdvar
        | PromqlAggOp::Avg
        | PromqlAggOp::LimitK { .. }
        | PromqlAggOp::LimitRatio => None,
    };

    match partial_kind {
        Some(kind) => Ok(PushdownPlan::PartialAggPushdown {
            kind,
            grouping: ast.grouping.clone(),
            hard_memory_budget_bytes,
        }),
        None => Ok(PushdownPlan::RawSeriesStreamFallback {
            reason: FallbackReason::NonMergeableAggregation(op),
            hard_memory_budget_bytes,
        }),
    }
}

/// Role of the replica chosen to serve a tablet read (`D7`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SelectedReadRole {
    /// Routed to the active `Primary` holding a valid monotonic read lease (default strong-consistent read).
    PrimaryLease,
    /// Offloaded to a healthy, caught-up `Secondary` whose `committed_seq >= min_visible_seq` (D7).
    SecondaryOffload,
}

/// Historical donor fallback target attached when a newly enrolled primary/secondary is still backfilling
/// historical slices while a healthy donor replica holds complete coverage (`GapDisposition::RepairInProgressCanFallback`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoricalFallbackTarget {
    pub donor_node: NodeId,
    pub missing_time_ranges: Vec<TimeRange>,
}

/// Planned read execution for one target tablet at a fixed [`ReadWatermark`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedTabletRead {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub target_node: NodeId,
    pub role: SelectedReadRole,
    pub watermark: ReadWatermark,
    /// Sorted authorized `ScopeId`s to scan inside this tablet (strictly isolated from other tenants).
    pub target_scopes: Vec<ScopeId>,
    pub effective_time_range: TimeRange,
    pub historical_fallback: Option<HistoricalFallbackTarget>,
}

/// Coalesced query RPC plan bundling all [`PlannedTabletRead`]s destined for `target_node`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeQueryRpcPlan {
    pub target_node: NodeId,
    pub tablet_reads: Vec<PlannedTabletRead>,
}

/// Complete D7 / M4 query fanout execution plan produced by [`plan_query_fanout`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryFanoutPlan {
    pub catalog_version: u64,
    pub effective_time_range: TimeRange,
    /// `true` if at least one `Promoted` scope spanned `T_switch` and expanded across both `SHARED` and dedicated groups.
    pub spans_promotion_switch: bool,
    pub pushdown: PushdownPlan,
    pub memory_tracker: QueryMemoryTracker,
    pub tablet_reads: Vec<PlannedTabletRead>,
    pub node_plans: Vec<NodeQueryRpcPlan>,
}

fn find_healthy_donor_covering(
    tablet: &crate::topology::TabletRouteEntry,
    donor_node: NodeId,
    missing_ranges: &[TimeRange],
) -> bool {
    if !donor_node.is_valid() {
        return false;
    }
    let candidates = tablet.secondary.iter().chain(tablet.retained_donors.iter());
    for rep in candidates {
        if rep.node_id == donor_node && rep.healthy {
            let all_covered = missing_ranges.iter().all(|&mr| {
                matches!(
                    rep.coverage.evaluate_query(TabletSeq::ZERO, mr),
                    CoverageCheck::Complete
                )
            });
            if all_covered {
                return true;
            }
        }
    }
    false
}

/// Plans a D7 strong-consistent multi-tablet query across `ctx.authorized_scopes`:
/// - Expands `Shared` macro-segment subsets, `Dedicated` groups, and `Promoted` `T_switch` dual-group unions;
/// - Defaults to `Primary` (verifying `read_lease_valid`); offloads to `Secondary` when `min_visible_seq`
///   is supplied and `Secondary` holds complete coverage at `committed_seq >= min_visible_seq`;
/// - Fails closed with tenant-sanitized [`RouterError::CoverageGap`] if any required slice is uncovered;
/// - Classifies the PromQL AST into [`PushdownPlan::PartialAggPushdown`] vs. M4 [`PushdownPlan::RawSeriesStreamFallback`].
#[allow(clippy::too_many_arguments)]
pub fn plan_query_fanout(
    ctx: &AuthorizedReadContext,
    start_ms: i64,
    end_ms: i64,
    lookback_ms: i64,
    min_visible_seq: Option<TabletSeq>,
    ast: &QueryAstSummary,
    hard_memory_budget_bytes: usize,
    snapshot: &RoutingTableSnapshot,
) -> Result<QueryFanoutPlan> {
    if start_ms > end_ms || lookback_ms < 0 {
        return Err(RouterError::InvalidTimeWindow {
            start_ms,
            end_ms,
            lookback_ms,
        });
    }
    let effective_start = start_ms.saturating_sub(lookback_ms);
    let effective_time_range = TimeRange::inclusive(effective_start, end_ms)?;
    let memory_tracker = QueryMemoryTracker::new(hard_memory_budget_bytes)?;

    let mut by_tablet: BTreeMap<
        (ScopeGroupId, TabletId),
        (&crate::topology::TabletRouteEntry, Vec<ScopeId>),
    > = BTreeMap::new();
    let mut spans_promotion_switch = false;

    for &scope_id in &ctx.authorized_scopes {
        if let ScopePlacement::Promoted(p) = snapshot.scope_placement(scope_id)? {
            if effective_time_range.min_ts < p.switch_ts_ms
                && effective_time_range.max_ts >= p.switch_ts_ms
            {
                spans_promotion_switch = true;
            }
        }
        let targets = snapshot.resolve_query_tablets_for_scope(scope_id, effective_time_range)?;
        for (group_id, tablet) in targets {
            let (_, scopes) = by_tablet
                .entry((group_id, tablet.tablet_id))
                .or_insert_with(|| (tablet, Vec::new()));
            if let Err(pos) = scopes.binary_search(&scope_id) {
                scopes.insert(pos, scope_id);
            }
        }
    }

    let pushdown = classify_promql_pushdown(ast, spans_promotion_switch, hard_memory_budget_bytes)?;

    let mut tablet_reads = Vec::with_capacity(by_tablet.len());
    let mut raw_gaps: Vec<CoverageGap> = Vec::new();

    for ((scope_group, tablet_id), (tablet, target_scopes)) in by_tablet {
        // Compute exact owned sub-interval for `target_scopes` on `(scope_group, tablet_id)` (clipping across `T_switch`, RTR-DEF-4).
        let owned_sub_ranges = snapshot.owned_time_ranges_for_tablet(
            scope_group,
            tablet_id,
            &target_scopes,
            effective_time_range,
        );
        let tablet_time_range = match (owned_sub_ranges.first(), owned_sub_ranges.last()) {
            (Some(first), Some(last)) => TimeRange::inclusive(first.min_ts, last.max_ts)?,
            _ => effective_time_range,
        };

        // 1) Try D7 Secondary offload ONLY when `min_visible_seq` is explicitly supplied,
        //    secondary is healthy, `committed_seq >= req_seq`, and coverage at `sec.committed_seq` is gap-free (RTR-NOTE-2).
        if let Some(req_seq) = min_visible_seq {
            if let Some(sec) = &tablet.secondary {
                if sec.healthy
                    && sec.committed_seq >= req_seq
                    && matches!(
                        sec.coverage
                            .evaluate_query(sec.committed_seq, tablet_time_range),
                        CoverageCheck::Complete
                    )
                {
                    tablet_reads.push(PlannedTabletRead {
                        scope_group,
                        tablet_id,
                        target_node: sec.node_id,
                        role: SelectedReadRole::SecondaryOffload,
                        watermark: ReadWatermark::new(tablet.epoch, sec.committed_seq),
                        target_scopes,
                        effective_time_range: tablet_time_range,
                        historical_fallback: None,
                    });
                    continue;
                }
            }
        }

        // 2) Default strong-consistent read via Primary holding valid monotonic read lease (D3 / D7 / RTR-DEF-4).
        if !tablet.primary.healthy {
            return Err(RouterError::primary_unavailable(
                ctx.is_platform_admin,
                &ctx.authorized_scopes,
                scope_group,
                tablet_id,
                tablet.primary.node_id,
            ));
        }
        if !tablet.primary.read_lease_valid {
            return Err(RouterError::primary_lease_unavailable(
                ctx.is_platform_admin,
                &ctx.authorized_scopes,
                scope_group,
                tablet_id,
                tablet.epoch,
            ));
        }
        if let Some(req_seq) = min_visible_seq {
            if tablet.primary.committed_seq < req_seq {
                return Err(RouterError::read_watermark_not_reached(
                    ctx.is_platform_admin,
                    &ctx.authorized_scopes,
                    scope_group,
                    tablet_id,
                    tablet.primary.committed_seq,
                    req_seq,
                ));
            }
        }

        let watermark = ReadWatermark::new(tablet.epoch, tablet.primary.committed_seq);
        match tablet
            .primary
            .coverage
            .evaluate_query(watermark.committed_seq, tablet_time_range)
        {
            CoverageCheck::Complete => {
                tablet_reads.push(PlannedTabletRead {
                    scope_group,
                    tablet_id,
                    target_node: tablet.primary.node_id,
                    role: SelectedReadRole::PrimaryLease,
                    watermark,
                    target_scopes,
                    effective_time_range: tablet_time_range,
                    historical_fallback: None,
                });
            }
            CoverageCheck::WatermarkLagging {
                committed_seq,
                required_seq,
            } => {
                return Err(RouterError::read_watermark_not_reached(
                    ctx.is_platform_admin,
                    &ctx.authorized_scopes,
                    scope_group,
                    tablet_id,
                    committed_seq,
                    required_seq,
                ));
            }
            CoverageCheck::Gap(gap) => {
                if let GapDisposition::RepairInProgressCanFallback { source_node } = gap.disposition
                {
                    if find_healthy_donor_covering(tablet, source_node, &gap.missing_time_ranges) {
                        tablet_reads.push(PlannedTabletRead {
                            scope_group,
                            tablet_id,
                            target_node: tablet.primary.node_id,
                            role: SelectedReadRole::PrimaryLease,
                            watermark,
                            target_scopes,
                            effective_time_range: tablet_time_range,
                            historical_fallback: Some(HistoricalFallbackTarget {
                                donor_node: source_node,
                                missing_time_ranges: gap.missing_time_ranges,
                            }),
                        });
                        continue;
                    }
                }
                raw_gaps.push(gap);
            }
        }
    }

    if !raw_gaps.is_empty() {
        let sanitized = DiagnosticFilter::sanitize_coverage_gaps(
            ctx,
            snapshot,
            effective_time_range,
            &raw_gaps,
        );
        return Err(RouterError::CoverageGap { gaps: sanitized });
    }

    let mut by_node: BTreeMap<NodeId, Vec<PlannedTabletRead>> = BTreeMap::new();
    for tr in &tablet_reads {
        by_node.entry(tr.target_node).or_default().push(tr.clone());
    }
    let node_plans = by_node
        .into_iter()
        .map(|(target_node, tablet_reads)| NodeQueryRpcPlan {
            target_node,
            tablet_reads,
        })
        .collect();

    Ok(QueryFanoutPlan {
        catalog_version: snapshot.catalog_version(),
        effective_time_range,
        spans_promotion_switch,
        pushdown,
        memory_tracker,
        tablet_reads,
        node_plans,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topology::{RoutingTableBuilder, ScopeGroupTopology};

    #[test]
    fn canonicalize_labels_rejects_duplicates_missing_metric_and_bad_utf8() {
        assert!(canonicalize_labels([(&b"__name__"[..], &b""[..])]).is_err());
        assert!(canonicalize_labels([(&b"host"[..], &b"n1"[..])]).is_err());
        assert!(canonicalize_labels([
            (&b"__name__"[..], &b"up"[..]),
            (&b"host"[..], &b"n1"[..]),
            (&b"host"[..], &b"n2"[..]),
        ])
        .is_err());
        assert!(
            canonicalize_labels([(&b"__name__"[..], &b"up"[..]), (&[0xff][..], &b"n1"[..]),])
                .is_err()
        );
    }

    #[test]
    fn single_node_dev_cluster_coalesces_all_32_tablets_into_one_node_rpc() {
        let single_node = [NodeId(1)];
        let shared = ScopeGroupTopology::uniform(
            ScopeGroupId::SHARED,
            32,
            1,
            &single_node,
            Epoch(1),
            TabletSeq(1),
        )
        .expect("shared");
        let ded = ScopeGroupTopology::uniform(
            ScopeGroupId(1),
            32,
            100,
            &single_node,
            Epoch(1),
            TabletSeq(1),
        )
        .expect("ded");
        let mut b = RoutingTableBuilder::new(1);
        b.add_scope_group(shared).add_scope_group(ded);
        b.register_scope(
            crate::route_key::RouteKey::parse_user_key("dev:app").expect("rk"),
            ScopeId(10),
            ScopePlacement::Dedicated {
                group_id: ScopeGroupId(1),
            },
        )
        .expect("reg");
        let snap = b.build().expect("snap");

        let batch: Vec<IncomingWriteSeries> = (0..256u32)
            .map(|i| IncomingWriteSeries {
                raw_labels: vec![
                    (b"__name__".to_vec(), b"dev_metric".to_vec()),
                    (b"idx".to_vec(), format!("s-{i}").into_bytes()),
                ],
                samples: vec![IncomingSample::float(1_000, f64::from(i))],
            })
            .collect();

        let plan = plan_decoded_write_batch(ScopeId(10), [0xab; 32], &batch, 1_000, &snap)
            .expect("single-node plan");
        assert_eq!(plan.total_tablet_sub_batches, 32);
        assert_eq!(plan.node_plans.len(), 1);
        assert_eq!(plan.node_plans[0].target_node, NodeId(1));
        assert_eq!(plan.node_plans[0].sub_batches.len(), 32);
    }

    #[test]
    fn topk_or_bottomk_zero_routes_to_fallback() {
        for op in [PromqlAggOp::TopK { k: 0 }, PromqlAggOp::BottomK { k: 0 }] {
            let plan = classify_promql_pushdown(
                &QueryAstSummary::aggregation(op, GroupingModifier::None),
                false,
                4096,
            )
            .expect("zero k");
            assert_eq!(
                plan,
                PushdownPlan::RawSeriesStreamFallback {
                    reason: FallbackReason::ZeroKParameter,
                    hard_memory_budget_bytes: 4096,
                }
            );
        }
    }

    #[test]
    fn stitch_cross_switch_instant_sample_enforces_left_open_lookback_and_zero_lookback_exact_match(
    ) {
        let eval_ts = 10_000i64;
        let lookback = 300_000i64;
        let exact_lower_bound = eval_ts - lookback; // -290_000

        // 1) Exact lower boundary `ts == eval_ts - lookback` MUST be excluded (`(eval_ts - lookback, eval_ts]`).
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[(exact_lower_bound, SampleValue::Float(1.0))],
                &[],
                eval_ts,
                lookback,
            ),
            None
        );
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[],
                &[(exact_lower_bound, SampleValue::Float(2.0))],
                eval_ts,
                lookback,
            ),
            None
        );

        // 2) `ts == eval_ts - lookback + 1` is strictly inside `(eval_ts - lookback, eval_ts]` and matches.
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[
                    (exact_lower_bound, SampleValue::Float(1.0)),
                    (exact_lower_bound + 1, SampleValue::Float(3.5)),
                ],
                &[],
                eval_ts,
                lookback,
            ),
            Some(SampleValue::Float(3.5))
        );

        // 3) `lookback_ms == 0` still matches a sample at exact `ts == eval_ts` while excluding `eval_ts - 1`.
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[(eval_ts - 1, SampleValue::Float(9.0))],
                &[],
                eval_ts,
                0,
            ),
            None
        );
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[(eval_ts, SampleValue::Float(7.0))],
                &[(eval_ts, SampleValue::Float(11.0))],
                eval_ts,
                0,
            ),
            Some(SampleValue::Float(11.0))
        );

        // 4) Negative `lookback_ms` returns `None`, and latest `StaleNaN` suppresses the series.
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[(eval_ts, SampleValue::Float(5.0))],
                &[],
                eval_ts,
                -1,
            ),
            None
        );
        let stale = SampleValue::Float(f64::from_bits(hourwing_remote::histogram::STALE_NAN_BITS));
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[(eval_ts - 10, SampleValue::Float(5.0))],
                &[(eval_ts - 5, stale)],
                eval_ts,
                lookback,
            ),
            None
        );

        // 5) `i64::MIN` boundary & `checked_sub` underflow:
        //    - Exact `eval_ts_ms - lookback_ms == i64::MIN` excludes `ts == i64::MIN` (`None`);
        //    - Underflow `eval_ts_ms - lookback_ms < i64::MIN` strictly includes `ts == i64::MIN` (`Some`).
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[(i64::MIN, SampleValue::Float(42.0))],
                &[],
                i64::MIN + 10,
                10,
            ),
            None
        );
        assert_eq!(
            stitch_cross_switch_instant_sample(
                &[(i64::MIN, SampleValue::Float(42.0))],
                &[],
                i64::MIN + 5,
                300_000,
            ),
            Some(SampleValue::Float(42.0))
        );
    }
}

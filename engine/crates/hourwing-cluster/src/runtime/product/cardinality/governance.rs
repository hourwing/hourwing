// SPDX-License-Identifier: Apache-2.0
//! Bounded-memory user-visible churn governance (W8):
//! - Zero-padding schema active-series accounting (`SchemaRegistry`)
//! - Rolling 1-minute windowed new-series rate & `Exact32 -> HLL256` changing-label attribution
//! - Tenant-scoped HTTP 429 contributor explanation
//! - Cluster-wide snapshot serialization & aggregation across primaries

use super::{CardinalityConfig, FastHashMap};
use hourwing_router::{QuotaDimension, QuotaLimits, RouteKey};
use hourwing_tablet_contract::{CanonicalLabel, ScopeId};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const DEFAULT_GOVERNANCE_WINDOW_SECS: u64 = 900;
pub(crate) const MIN_GOVERNANCE_WINDOW_SECS: u64 = 60;
pub(crate) const MAX_GOVERNANCE_WINDOW_SECS: u64 = 3600;
pub(crate) const MAX_GOVERNANCE_LIMIT: usize = 100;

const CHURN_BUCKET_MS: i64 = 60_000;
const MAX_CHURN_BUCKETS: i64 = 60;
const MAX_LABEL_NAMES: usize = 4096;
const MAX_SCHEMAS: usize = 8192;
const MAX_CHURN_METRICS_PER_SCOPE_BUCKET: usize = 128;
const MAX_CHURN_LABELS_PER_METRIC: usize = 24;
const MAX_CHURN_LABELS_PER_SCOPE: usize = 64;
const MAX_STACK_LABELS: usize = 64;
const EXACT_SKETCH_CAP: usize = 32;
const HLL_REGISTERS: usize = 256;
const OVERFLOW_METRIC: &str = "__other__";
const UNKNOWN_METRIC: &str = "__unknown__";

/// Cross-node deterministic 64-bit hash (FNV-1a + splitmix64 avalanche).
#[inline]
pub(crate) fn deterministic_hash64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[inline]
fn hll_add(regs: &mut [u8; HLL_REGISTERS], h: u64) {
    let idx = (h >> 56) as usize;
    // Sentinel 1 bit at bit 7 bounds leading_zeros() to 0..=56 => rho in 1..=57.
    let w = (h << 8) | 0x80;
    let rho = (w.leading_zeros() as u8) + 1;
    if rho > regs[idx] {
        regs[idx] = rho;
    }
}

/// Sparse-to-dense distinct-value sketch: exact up to 32 hashes, then 256-byte HyperLogLog (`p = 8`).
/// Strictly bounded at <= 256 bytes and mergeable across time buckets and storage nodes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "k", content = "v")]
pub(crate) enum ValueSketch {
    #[serde(rename = "e")]
    Exact(Vec<u64>),
    #[serde(rename = "h")]
    Hll(Vec<u8>),
}

impl Default for ValueSketch {
    fn default() -> Self {
        Self::Exact(Vec::new())
    }
}

impl ValueSketch {
    #[inline]
    pub(crate) fn insert_bytes(&mut self, value: &[u8]) {
        self.insert_hash(deterministic_hash64(value));
    }

    pub(crate) fn insert_hash(&mut self, h: u64) {
        match self {
            Self::Exact(hashes) => {
                if hashes.contains(&h) {
                    return;
                }
                if hashes.len() < EXACT_SKETCH_CAP {
                    hashes.push(h);
                } else {
                    let mut regs = [0u8; HLL_REGISTERS];
                    for &existing in hashes.iter() {
                        hll_add(&mut regs, existing);
                    }
                    hll_add(&mut regs, h);
                    *self = Self::Hll(regs.to_vec());
                }
            }
            Self::Hll(regs) => {
                if let Ok(arr) = <&mut [u8; HLL_REGISTERS]>::try_from(regs.as_mut_slice()) {
                    hll_add(arr, h);
                }
            }
        }
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        match other {
            Self::Exact(hashes) => {
                for &h in hashes {
                    self.insert_hash(h);
                }
            }
            Self::Hll(other_regs) => {
                if other_regs.len() != HLL_REGISTERS {
                    return;
                }
                match self {
                    Self::Exact(hashes) => {
                        let mut regs = [0u8; HLL_REGISTERS];
                        regs.copy_from_slice(other_regs);
                        for &h in hashes.iter() {
                            hll_add(&mut regs, h);
                        }
                        *self = Self::Hll(regs.to_vec());
                    }
                    Self::Hll(regs) => {
                        if regs.len() != HLL_REGISTERS {
                            *regs = other_regs.clone();
                        } else {
                            for (dst, &src) in regs.iter_mut().zip(other_regs.iter()) {
                                if src > *dst {
                                    *dst = src;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn estimate(&self) -> u64 {
        match self {
            Self::Exact(hashes) => hashes.len() as u64,
            Self::Hll(regs) => {
                if regs.len() != HLL_REGISTERS {
                    return 0;
                }
                let m = HLL_REGISTERS as f64;
                let alpha_m = 0.7213 / (1.0 + 1.079 / m);
                let mut harmonic_sum = 0.0f64;
                let mut zeros = 0usize;
                for &r in regs {
                    if r == 0 {
                        zeros += 1;
                    }
                    harmonic_sum += 2.0f64.powi(-i32::from(r));
                }
                let raw = alpha_m * m * m / harmonic_sum;
                let est = if raw <= 2.5 * m && zeros > 0 {
                    m * (m / zeros as f64).ln()
                } else {
                    raw
                };
                est.round().max((EXACT_SKETCH_CAP + 1) as f64) as u64
            }
        }
    }

    pub(crate) fn approx_bytes(&self) -> usize {
        match self {
            Self::Exact(hashes) => hashes.capacity() * size_of::<u64>(),
            Self::Hll(regs) => regs.capacity(),
        }
    }
}

type PackedSplit<'a> = std::slice::Split<'a, u8, fn(&u8) -> bool>;

/// Zero-allocation iterator over `name 0xFF value 0xFF ...` packed canonical labels.
pub(crate) struct PackedLabelsIter<'a> {
    parts: Option<PackedSplit<'a>>,
}

impl<'a> PackedLabelsIter<'a> {
    #[inline]
    pub(crate) fn new(packed: &'a [u8]) -> Self {
        let split_fn: fn(&u8) -> bool = |b| *b == 0xff;
        Self {
            parts: packed
                .strip_suffix(&[0xff])
                .map(|body| body.split(split_fn)),
        }
    }
}

impl<'a> Iterator for PackedLabelsIter<'a> {
    type Item = (&'a str, &'a str);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let parts = self.parts.as_mut()?;
        loop {
            let k = parts.next()?;
            let v = parts.next()?;
            if let (Ok(name), Ok(value)) = (std::str::from_utf8(k), std::str::from_utf8(v)) {
                return Some((name, value));
            }
        }
    }
}

#[derive(Clone, Debug)]
struct SeriesSchema {
    scope: ScopeId,
    metric: Box<str>,
    /// Interned label name IDs (excluding `__name__`), sorted ascending.
    label_ids: Box<[u16]>,
}

/// Bounded intern table mapping `(scope, __name__, sorted_label_names)` to compact `u32` IDs.
pub(crate) struct SchemaRegistry {
    label_names: Vec<Box<str>>,
    label_name_ids: FastHashMap<Box<str>, u16>,
    /// Index 0 is reserved for unknown / overflow series.
    schemas: Vec<SeriesSchema>,
    schema_buckets: FastHashMap<u64, Vec<u32>>,
    active_by_schema: FastHashMap<u32, u64>,
    overflow_active_by_scope: FastHashMap<ScopeId, u64>,
}

impl Default for SchemaRegistry {
    fn default() -> Self {
        Self {
            label_names: Vec::new(),
            label_name_ids: FastHashMap::new(),
            schemas: vec![SeriesSchema {
                scope: ScopeId::DEFAULT,
                metric: UNKNOWN_METRIC.into(),
                label_ids: Box::new([]),
            }],
            schema_buckets: FastHashMap::new(),
            active_by_schema: FastHashMap::new(),
            overflow_active_by_scope: FastHashMap::new(),
        }
    }
}

impl SchemaRegistry {
    fn intern_label_name(&mut self, name: &str) -> Option<u16> {
        if let Some(&id) = self.label_name_ids.get(name) {
            return Some(id);
        }
        if self.label_names.len() >= MAX_LABEL_NAMES {
            return None;
        }
        let id = u16::try_from(self.label_names.len()).ok()?;
        let owned: Box<str> = name.into();
        self.label_names.push(owned.clone());
        self.label_name_ids.insert(owned, id);
        Some(id)
    }

    #[inline]
    fn label_name(&self, id: u16) -> Option<&str> {
        self.label_names.get(usize::from(id)).map(Box::as_ref)
    }

    fn schema_hash(scope: ScopeId, metric: &str, label_ids: &[u16]) -> u64 {
        let mut h = deterministic_hash64(metric.as_bytes())
            ^ (u64::from(scope.0).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        for &id in label_ids {
            h = h.rotate_left(13) ^ u64::from(id).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        }
        h
    }

    fn intern_schema(&mut self, scope: ScopeId, metric: &str, label_ids: &[u16]) -> u32 {
        let hash = Self::schema_hash(scope, metric, label_ids);
        if let Some(candidates) = self.schema_buckets.get(&hash) {
            for &sid in candidates {
                if let Some(s) = self.schemas.get(sid as usize) {
                    if s.scope == scope
                        && s.metric.as_ref() == metric
                        && s.label_ids.as_ref() == label_ids
                    {
                        return sid;
                    }
                }
            }
        }
        if self.schemas.len() > MAX_SCHEMAS {
            return 0;
        }
        let Ok(sid) = u32::try_from(self.schemas.len()) else {
            return 0;
        };
        self.schemas.push(SeriesSchema {
            scope,
            metric: metric.into(),
            label_ids: label_ids.into(),
        });
        self.schema_buckets.entry(hash).or_default().push(sid);
        sid
    }

    pub(crate) fn intern_from_packed(&mut self, scope: ScopeId, packed: &[u8]) -> u32 {
        let mut metric = UNKNOWN_METRIC;
        let mut stack_ids = [0u16; MAX_STACK_LABELS];
        let mut len = 0usize;
        for (name, value) in PackedLabelsIter::new(packed) {
            if name == "__name__" {
                metric = value;
            } else if len < MAX_STACK_LABELS {
                if let Some(id) = self.intern_label_name(name) {
                    stack_ids[len] = id;
                    len += 1;
                }
            }
        }
        let slice = &mut stack_ids[..len];
        slice.sort_unstable();
        self.intern_schema(scope, metric, slice)
    }

    pub(crate) fn intern_from_labels(&mut self, scope: ScopeId, labels: &[CanonicalLabel]) -> u32 {
        let mut metric = UNKNOWN_METRIC;
        let mut stack_ids = [0u16; MAX_STACK_LABELS];
        let mut len = 0usize;
        for lbl in labels {
            if lbl.name == "__name__" {
                metric = lbl.value.as_str();
            } else if len < MAX_STACK_LABELS {
                if let Some(id) = self.intern_label_name(&lbl.name) {
                    stack_ids[len] = id;
                    len += 1;
                }
            }
        }
        let slice = &mut stack_ids[..len];
        slice.sort_unstable();
        self.intern_schema(scope, metric, slice)
    }

    #[inline]
    pub(crate) fn add_active(&mut self, scope: ScopeId, schema_id: u32, delta: u64) {
        if delta == 0 {
            return;
        }
        if schema_id == 0 {
            *self.overflow_active_by_scope.entry(scope).or_default() += delta;
        } else {
            *self.active_by_schema.entry(schema_id).or_default() += delta;
        }
    }

    #[inline]
    pub(crate) fn sub_active(&mut self, scope: ScopeId, schema_id: u32, delta: u64) {
        if delta == 0 {
            return;
        }
        if schema_id == 0 {
            if let hashbrown::hash_map::Entry::Occupied(mut e) =
                self.overflow_active_by_scope.entry(scope)
            {
                let next = e.get().saturating_sub(delta);
                if next == 0 {
                    e.remove();
                } else {
                    *e.get_mut() = next;
                }
            }
        } else if let hashbrown::hash_map::Entry::Occupied(mut e) =
            self.active_by_schema.entry(schema_id)
        {
            let next = e.get().saturating_sub(delta);
            if next == 0 {
                e.remove();
            } else {
                *e.get_mut() = next;
            }
        }
    }

    #[inline]
    pub(crate) fn tracked_schemas(&self) -> usize {
        self.schemas.len().saturating_sub(1)
    }
}

#[derive(Default)]
struct MetricChurnBucket {
    new_series: u64,
    label_values: FastHashMap<u16, ValueSketch>,
}

#[derive(Default)]
struct LabelChurnBucket {
    new_series: u64,
    values: ValueSketch,
}

#[derive(Default)]
struct ScopeChurnBucket {
    new_series: u64,
    by_metric: FastHashMap<Box<str>, MetricChurnBucket>,
    by_label: FastHashMap<u16, LabelChurnBucket>,
}

#[derive(Default)]
struct ChurnBucket {
    by_scope: FastHashMap<ScopeId, ScopeChurnBucket>,
}

#[derive(Default)]
pub(crate) struct ChurnWindowTracker {
    buckets: BTreeMap<i64, ChurnBucket>,
}

impl ChurnWindowTracker {
    fn prune(&mut self, now_minute: i64) {
        let min_keep = now_minute.saturating_sub(MAX_CHURN_BUCKETS);
        while let Some((&m, _)) = self.buckets.first_key_value() {
            if m < min_keep {
                self.buckets.pop_first();
            } else {
                break;
            }
        }
    }

    pub(crate) fn record_new_series_packed(
        &mut self,
        registry: &mut SchemaRegistry,
        wall_ms: i64,
        scope: ScopeId,
        packed: &[u8],
    ) {
        let minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        self.prune(minute);
        let mut metric = UNKNOWN_METRIC;
        let mut label_pairs = [(0u16, 0u64); MAX_STACK_LABELS];
        let mut label_count = 0usize;
        for (name, value) in PackedLabelsIter::new(packed) {
            if name == "__name__" {
                metric = value;
            } else if label_count < MAX_STACK_LABELS {
                if let Some(lid) = registry.intern_label_name(name) {
                    label_pairs[label_count] = (lid, deterministic_hash64(value.as_bytes()));
                    label_count += 1;
                }
            }
        }
        let bucket = self.buckets.entry(minute).or_default();
        let scope_bucket = bucket.by_scope.entry(scope).or_default();
        scope_bucket.new_series += 1;

        let metric_entry = if let Some(existing) = scope_bucket.by_metric.get_mut(metric) {
            existing
        } else if scope_bucket.by_metric.len() < MAX_CHURN_METRICS_PER_SCOPE_BUCKET {
            scope_bucket.by_metric.entry(metric.into()).or_default()
        } else {
            scope_bucket
                .by_metric
                .entry(OVERFLOW_METRIC.into())
                .or_default()
        };
        metric_entry.new_series += 1;
        for &(lid, vhash) in &label_pairs[..label_count] {
            if let Some(sketch) = metric_entry.label_values.get_mut(&lid) {
                sketch.insert_hash(vhash);
            } else if metric_entry.label_values.len() < MAX_CHURN_LABELS_PER_METRIC {
                let mut sketch = ValueSketch::default();
                sketch.insert_hash(vhash);
                metric_entry.label_values.insert(lid, sketch);
            }
        }

        for &(lid, vhash) in &label_pairs[..label_count] {
            if let Some(lbl) = scope_bucket.by_label.get_mut(&lid) {
                lbl.new_series += 1;
                lbl.values.insert_hash(vhash);
            } else if scope_bucket.by_label.len() < MAX_CHURN_LABELS_PER_SCOPE {
                let mut lbl = LabelChurnBucket {
                    new_series: 1,
                    values: ValueSketch::default(),
                };
                lbl.values.insert_hash(vhash);
                scope_bucket.by_label.insert(lid, lbl);
            }
        }
    }

    pub(crate) fn approx_bytes(&self) -> usize {
        let mut total = 0usize;
        for bucket in self.buckets.values() {
            for sb in bucket.by_scope.values() {
                total += sb.by_metric.allocation_size() + sb.by_label.allocation_size();
                for (name, mb) in &sb.by_metric {
                    total += name.len() + mb.label_values.allocation_size();
                    for sk in mb.label_values.values() {
                        total += sk.approx_bytes();
                    }
                }
                for lb in sb.by_label.values() {
                    total += lb.values.approx_bytes();
                }
            }
        }
        total
    }
}

pub(crate) struct GovernanceState {
    pub enabled: bool,
    pub registry: SchemaRegistry,
    pub churn: ChurnWindowTracker,
    pub quota_rejections: u64,
}

impl GovernanceState {
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            registry: SchemaRegistry::default(),
            churn: ChurnWindowTracker::default(),
            quota_rejections: 0,
        }
    }

    pub(crate) fn snapshot(
        &mut self,
        wall_ms: i64,
        window_ms: i64,
        active_by_scope: &FastHashMap<ScopeId, u64>,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> NodeGovernanceSnapshot {
        let now_minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        self.churn.prune(now_minute);
        let allowed = |s: ScopeId| scope_filter.is_none_or(|set| set.contains(&s));

        let active_by_scope_total: BTreeMap<u32, u64> = active_by_scope
            .iter()
            .filter(|(&s, &c)| c > 0 && allowed(s))
            .map(|(&s, &c)| (s.0, c))
            .collect();
        let overflow_active_by_scope: BTreeMap<u32, u64> = self
            .registry
            .overflow_active_by_scope
            .iter()
            .filter(|(&s, &c)| c > 0 && allowed(s))
            .map(|(&s, &c)| (s.0, c))
            .collect();

        let mut active_schemas = Vec::new();
        for (&sid, &count) in &self.registry.active_by_schema {
            if count == 0 {
                continue;
            }
            if let Some(schema) = self.registry.schemas.get(sid as usize) {
                if !allowed(schema.scope) {
                    continue;
                }
                let labels: Vec<String> = schema
                    .label_ids
                    .iter()
                    .filter_map(|&lid| self.registry.label_name(lid).map(str::to_owned))
                    .collect();
                active_schemas.push(ActiveSchemaSnapshot {
                    scope_id: schema.scope.0,
                    metric: schema.metric.to_string(),
                    labels,
                    active_series: count,
                });
            }
        }

        // Merge churn buckets across `[now_minute - window_buckets + 1, now_minute]`.
        let window_buckets = (window_ms.max(CHURN_BUCKET_MS) + CHURN_BUCKET_MS - 1)
            .div_euclid(CHURN_BUCKET_MS)
            .clamp(1, MAX_CHURN_BUCKETS);
        let min_minute = now_minute.saturating_sub(window_buckets - 1);

        struct MergedScope {
            new_series: u64,
            metrics: BTreeMap<String, (u64, BTreeMap<String, ValueSketch>)>,
            labels: BTreeMap<String, (u64, ValueSketch)>,
        }
        let mut merged: BTreeMap<u32, MergedScope> = BTreeMap::new();
        for (&minute, bucket) in self.churn.buckets.range(min_minute..=now_minute) {
            let _ = minute;
            for (&scope, sb) in &bucket.by_scope {
                if !allowed(scope) || sb.new_series == 0 {
                    continue;
                }
                let entry = merged.entry(scope.0).or_insert_with(|| MergedScope {
                    new_series: 0,
                    metrics: BTreeMap::new(),
                    labels: BTreeMap::new(),
                });
                entry.new_series += sb.new_series;
                for (metric, mb) in &sb.by_metric {
                    let (m_new, m_lbls) = entry
                        .metrics
                        .entry(metric.to_string())
                        .or_insert_with(|| (0, BTreeMap::new()));
                    *m_new += mb.new_series;
                    for (&lid, sk) in &mb.label_values {
                        if let Some(lname) = self.registry.label_name(lid) {
                            m_lbls.entry(lname.to_owned()).or_default().merge(sk);
                        }
                    }
                }
                for (&lid, lb) in &sb.by_label {
                    if let Some(lname) = self.registry.label_name(lid) {
                        let (l_new, l_sk) = entry
                            .labels
                            .entry(lname.to_owned())
                            .or_insert_with(|| (0, ValueSketch::default()));
                        *l_new += lb.new_series;
                        l_sk.merge(&lb.values);
                    }
                }
            }
        }

        let churn_scopes = merged
            .into_iter()
            .map(|(scope_id, ms)| ScopeChurnSnapshot {
                scope_id,
                new_series: ms.new_series,
                metrics: ms
                    .metrics
                    .into_iter()
                    .map(|(metric, (new_series, label_values))| MetricChurnSnapshot {
                        metric,
                        new_series,
                        label_values,
                    })
                    .collect(),
                labels: ms
                    .labels
                    .into_iter()
                    .map(|(label, (new_series, values))| LabelChurnSnapshot {
                        label,
                        new_series,
                        values,
                    })
                    .collect(),
            })
            .collect();

        NodeGovernanceSnapshot {
            enabled: self.enabled,
            wall_ms,
            tracked_schemas: self.registry.tracked_schemas(),
            sketch_bytes: self.churn.approx_bytes(),
            active_by_scope_total,
            overflow_active_by_scope,
            active_schemas,
            churn_scopes,
        }
    }

    /// Builds a tenant-safe, actionable HTTP 429 explanation naming the exact tripped quota
    /// and top contributing metrics + changing labels (combining tracked scope state and the
    /// offending batch's own labels). Never exposes raw `ScopeId` or sibling scope names.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn explain_quota_exceeded(
        &mut self,
        scope: ScopeId,
        route_key: &str,
        tenant_namespace: Option<&str>,
        dimension: QuotaDimension,
        limit: u64,
        observed: u64,
        limits: QuotaLimits,
        rate_estimate: Option<hourwing_router::CardinalityRateEstimate>,
        batch_packed_labels: &[&[u8]],
        wall_ms: i64,
    ) -> String {
        self.quota_rejections = self.quota_rejections.saturating_add(1);
        let quota_desc = match dimension {
            QuotaDimension::ActiveSeries => {
                format!(
                    "active_series (max_active_series={})",
                    limits.max_active_series
                )
            }
            QuotaDimension::NewSeriesRate => format!(
                "new_series_rate (new_series_burst={}, max_new_series_per_hour={})",
                limits.new_series_burst, limits.max_new_series_per_hour
            ),
            other => other.as_str().to_owned(),
        };
        let target_desc = match tenant_namespace {
            Some(ns) => format!("tenant \"{ns}\" (product \"{route_key}\")"),
            None => format!("product \"{route_key}\""),
        };

        // Gather existing scope metric counts & recent churn sketches (authorized scope only).
        let mut metric_counts: BTreeMap<String, u64> = BTreeMap::new();
        let mut label_sketches: BTreeMap<String, (u64, ValueSketch)> = BTreeMap::new();

        if dimension == QuotaDimension::ActiveSeries {
            for (&sid, &count) in &self.registry.active_by_schema {
                if count == 0 {
                    continue;
                }
                if let Some(schema) = self.registry.schemas.get(sid as usize) {
                    if schema.scope == scope {
                        *metric_counts.entry(schema.metric.to_string()).or_default() += count;
                    }
                }
            }
        }

        // Merge recent 15m churn window for this scope.
        let now_minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        let min_minute = now_minute.saturating_sub(14);
        for (_, bucket) in self.churn.buckets.range(min_minute..=now_minute) {
            if let Some(sb) = bucket.by_scope.get(&scope) {
                if dimension == QuotaDimension::NewSeriesRate {
                    for (m, mb) in &sb.by_metric {
                        *metric_counts.entry(m.to_string()).or_default() += mb.new_series;
                    }
                }
                for (&lid, lb) in &sb.by_label {
                    if let Some(lname) = self.registry.label_name(lid) {
                        let (cnt, sk) = label_sketches
                            .entry(lname.to_owned())
                            .or_insert_with(|| (0, ValueSketch::default()));
                        *cnt += lb.new_series;
                        sk.merge(&lb.values);
                    }
                }
            }
        }

        // Merge the offending batch's own labels so even the first over-limit batch has clear attribution.
        for &packed in batch_packed_labels {
            let mut metric = UNKNOWN_METRIC;
            for (k, v) in PackedLabelsIter::new(packed) {
                if k == "__name__" {
                    metric = v;
                } else {
                    let (cnt, sk) = label_sketches
                        .entry(k.to_owned())
                        .or_insert_with(|| (0, ValueSketch::default()));
                    *cnt += 1;
                    sk.insert_bytes(v.as_bytes());
                }
            }
            *metric_counts.entry(metric.to_owned()).or_default() += 1;
        }

        let mut top_metrics: Vec<(String, u64)> = metric_counts.into_iter().collect();
        top_metrics.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        top_metrics.truncate(3);

        let mut changing: Vec<(String, u64, u64)> = label_sketches
            .into_iter()
            .map(|(name, (cnt, sk))| (name, sk.estimate(), cnt))
            .filter(|(_, d, _)| *d > 1)
            .collect();
        changing.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let total_excess: u64 = changing.iter().map(|(_, d, _)| d.saturating_sub(1)).sum();
        changing.truncate(3);

        let mut msg = if let Some(est) = rate_estimate {
            let retry_str = match est.retry_after_ms {
                Some(ms) => ms.to_string(),
                None => "null".to_owned(),
            };
            let reason_str = match est.reason {
                hourwing_router::RateRecoveryReason::Refillable => {
                    "refillable_no_concurrency_estimate"
                }
                hourwing_router::RateRecoveryReason::ZeroRefillRate => "zero_refill_rate",
                hourwing_router::RateRecoveryReason::ExceedsBurstCapacity => {
                    "exceeds_burst_capacity"
                }
                hourwing_router::RateRecoveryReason::PendingInFlight => {
                    "pending_inflight_reservations"
                }
            };
            format!(
                "quota exceeded for {quota_desc} on {target_desc}: requested={} available={} burst={} refill_per_hour={} retry_after_ms={} ({reason_str})",
                est.requested, est.available, est.burst, est.refill_per_hour, retry_str
            )
        } else {
            format!(
                "quota exceeded for {quota_desc} on {target_desc}: observed {observed} > limit {limit}"
            )
        };
        if !top_metrics.is_empty() {
            let list: Vec<String> = top_metrics
                .iter()
                .map(|(m, c)| format!("{m}({c})"))
                .collect();
            msg.push_str("; top_metrics=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
        }
        if !changing.is_empty() && total_excess > 0 {
            let list: Vec<String> = changing
                .iter()
                .map(|(l, d, _)| {
                    let pct = (d.saturating_sub(1) as f64 / total_excess as f64) * 100.0;
                    format!("{l}({d} vals, {pct:.1}% churn)")
                })
                .collect();
            msg.push_str("; top_changing_labels=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
        }
        msg
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ActiveSchemaSnapshot {
    pub scope_id: u32,
    pub metric: String,
    pub labels: Vec<String>,
    pub active_series: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct MetricChurnSnapshot {
    pub metric: String,
    pub new_series: u64,
    pub label_values: BTreeMap<String, ValueSketch>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct LabelChurnSnapshot {
    pub label: String,
    pub new_series: u64,
    pub values: ValueSketch,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ScopeChurnSnapshot {
    pub scope_id: u32,
    pub new_series: u64,
    pub metrics: Vec<MetricChurnSnapshot>,
    pub labels: Vec<LabelChurnSnapshot>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct NodeGovernanceSnapshot {
    pub enabled: bool,
    pub wall_ms: i64,
    pub tracked_schemas: usize,
    pub sketch_bytes: usize,
    pub active_by_scope_total: BTreeMap<u32, u64>,
    pub overflow_active_by_scope: BTreeMap<u32, u64>,
    pub active_schemas: Vec<ActiveSchemaSnapshot>,
    pub churn_scopes: Vec<ScopeChurnSnapshot>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CardinalityStatusRpcRequest {
    pub window_ms: i64,
    pub scopes: Option<Vec<u32>>,
}

fn tenant_of(route_key: &str) -> String {
    if route_key == "default" || route_key == "platform" {
        return route_key.to_owned();
    }
    RouteKey::parse_user_key(route_key)
        .map(|rk| rk.namespace().to_owned())
        .unwrap_or_else(|_| route_key.split(':').next().unwrap_or(route_key).to_owned())
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}

/// Mass-conserving largest-remainder integer split of `total` proportional to `weights`.
fn distribute_proportional(total: u64, weights: &[(String, u64)]) -> Vec<(String, u64)> {
    let sum_w: u128 = weights.iter().map(|(_, w)| u128::from(*w)).sum();
    if total == 0 || sum_w == 0 {
        return Vec::new();
    }
    let mut allocs: Vec<(String, u64, u128)> = weights
        .iter()
        .filter(|(_, w)| *w > 0)
        .map(|(k, w)| {
            let num = u128::from(total) * u128::from(*w);
            let q = (num / sum_w) as u64;
            let rem = num % sum_w;
            (k.clone(), q, rem)
        })
        .collect();
    let assigned: u64 = allocs.iter().map(|(_, q, _)| *q).sum();
    let mut leftover = total.saturating_sub(assigned);
    allocs.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
    for entry in &mut allocs {
        if leftover == 0 {
            break;
        }
        entry.1 += 1;
        leftover -= 1;
    }
    allocs.into_iter().map(|(k, q, _)| (k, q)).collect()
}

/// Categorized peer failure class during cluster-wide governance collection (S5).
/// Safe to expose as category -> count without leaking node IDs or peer addresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PeerGovernanceFailureKind {
    Unsupported,
    Timeout,
    OversizedResponse,
    OversizedRequest,
    Busy,
    Disconnected,
    DecodeError,
    Rejected,
    Disabled,
    JoinError,
    Unknown,
}

/// Classifies a peer RPC `io::Error` by `io::ErrorKind` first, then by controlled remote error strings.
pub(crate) fn classify_peer_governance_error(err: &std::io::Error) -> PeerGovernanceFailureKind {
    let msg = err.to_string();
    match err.kind() {
        std::io::ErrorKind::TimedOut => return PeerGovernanceFailureKind::Timeout,
        std::io::ErrorKind::FileTooLarge => {
            return if msg.contains("peer request exceeds frame limit") {
                PeerGovernanceFailureKind::OversizedRequest
            } else {
                PeerGovernanceFailureKind::OversizedResponse
            };
        }
        std::io::ErrorKind::ConnectionAborted
        | std::io::ErrorKind::ConnectionReset
        | std::io::ErrorKind::ConnectionRefused
        | std::io::ErrorKind::BrokenPipe
        | std::io::ErrorKind::UnexpectedEof => return PeerGovernanceFailureKind::Disconnected,
        std::io::ErrorKind::InvalidData => {
            return if msg.contains("oversized peer frame") {
                PeerGovernanceFailureKind::OversizedResponse
            } else {
                PeerGovernanceFailureKind::DecodeError
            };
        }
        std::io::ErrorKind::PermissionDenied => return PeerGovernanceFailureKind::Rejected,
        _ => {}
    }
    if msg.contains("unknown peer RPC method") {
        PeerGovernanceFailureKind::Unsupported
    } else if msg.contains("peer response exceeds frame limit") {
        PeerGovernanceFailureKind::OversizedResponse
    } else if msg.contains("peer request exceeds frame limit") {
        PeerGovernanceFailureKind::OversizedRequest
    } else if msg.contains("peer busy") || msg.contains("lane is full") {
        PeerGovernanceFailureKind::Busy
    } else if msg.contains("timed out") || msg.contains("deadline") {
        PeerGovernanceFailureKind::Timeout
    } else if msg.contains("denied") || msg.contains("rejected") || msg.contains("forbidden") {
        PeerGovernanceFailureKind::Rejected
    } else {
        PeerGovernanceFailureKind::Unknown
    }
}

/// Structured outcome for one storage node (local or remote) during governance collection.
#[derive(Clone, Debug)]
pub(crate) enum PeerGovernanceOutcome {
    Complete(NodeGovernanceSnapshot),
    Disabled(NodeGovernanceSnapshot),
    FallbackActiveOnly {
        snapshot: NodeGovernanceSnapshot,
        cause: PeerGovernanceFailureKind,
    },
    Failed {
        cause: PeerGovernanceFailureKind,
    },
}

/// Aggregated, tenant-safe collection status across all queried storage nodes (no node IDs).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct GovernanceCollectionReport {
    pub total_nodes: usize,
    pub complete_nodes: usize,
    pub active_only_nodes: usize,
    pub disabled_nodes: usize,
    pub failed_nodes: usize,
    pub partial: bool,
    pub failure_counts: BTreeMap<PeerGovernanceFailureKind, usize>,
}

impl GovernanceCollectionReport {
    pub(crate) fn from_outcomes(
        outcomes: Vec<PeerGovernanceOutcome>,
    ) -> (Vec<NodeGovernanceSnapshot>, Self) {
        let mut snapshots = Vec::with_capacity(outcomes.len());
        let mut report = Self {
            total_nodes: outcomes.len(),
            ..Self::default()
        };
        for outcome in outcomes {
            match outcome {
                PeerGovernanceOutcome::Complete(snap) => {
                    report.complete_nodes += 1;
                    snapshots.push(snap);
                }
                PeerGovernanceOutcome::Disabled(snap) => {
                    report.disabled_nodes += 1;
                    snapshots.push(snap);
                }
                PeerGovernanceOutcome::FallbackActiveOnly { snapshot, cause } => {
                    report.active_only_nodes += 1;
                    report.partial = true;
                    *report.failure_counts.entry(cause).or_default() += 1;
                    snapshots.push(snapshot);
                }
                PeerGovernanceOutcome::Failed { cause } => {
                    report.failed_nodes += 1;
                    report.partial = true;
                    *report.failure_counts.entry(cause).or_default() += 1;
                }
            }
        }
        // Symmetric local + remote disabled semantics: only mark globally disabled if EVERY node
        // explicitly reported disabled; mixed enabled/disabled is partial with `disabled` reason.
        if report.disabled_nodes > 0 && report.disabled_nodes < report.total_nodes {
            report.partial = true;
            *report
                .failure_counts
                .entry(PeerGovernanceFailureKind::Disabled)
                .or_default() += report.disabled_nodes;
        }
        (snapshots, report)
    }

    /// Returns `false` ONLY when every queried node explicitly confirmed `enabled == false`.
    pub(crate) fn is_enabled(&self) -> bool {
        if self.total_nodes == 0 {
            return false;
        }
        !(self.disabled_nodes == self.total_nodes
            && self.complete_nodes == 0
            && self.active_only_nodes == 0
            && self.failed_nodes == 0)
    }
}

/// Defensively filters a node governance snapshot to the caller's authorized `scope_filter`
/// (enforcing gateway-side filtering in addition to source-side filtering).
pub(crate) fn filter_snapshot_scopes(
    snap: &mut NodeGovernanceSnapshot,
    scope_filter: &BTreeSet<ScopeId>,
) {
    snap.active_by_scope_total
        .retain(|sid, _| scope_filter.contains(&ScopeId(*sid)));
    snap.overflow_active_by_scope
        .retain(|sid, _| scope_filter.contains(&ScopeId(*sid)));
    snap.active_schemas
        .retain(|entry| scope_filter.contains(&ScopeId(entry.scope_id)));
    snap.churn_scopes
        .retain(|entry| scope_filter.contains(&ScopeId(entry.scope_id)));
}

/// Aggregates primary governance snapshots across all storage nodes into the public
/// `/api/v1/status/cardinality` JSON response.
#[allow(clippy::too_many_arguments)]
pub(crate) fn aggregate_cluster_governance(
    snapshots: &[NodeGovernanceSnapshot],
    scope_names: &BTreeMap<u32, String>,
    quota_config: &CardinalityConfig,
    default_limits: QuotaLimits,
    limit: usize,
    window_secs: u64,
    partial: bool,
) -> serde_json::Value {
    aggregate_cluster_governance_with_report(
        snapshots,
        scope_names,
        quota_config,
        default_limits,
        limit,
        window_secs,
        partial,
        false,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn aggregate_cluster_governance_with_report(
    snapshots: &[NodeGovernanceSnapshot],
    scope_names: &BTreeMap<u32, String>,
    quota_config: &CardinalityConfig,
    default_limits: QuotaLimits,
    limit: usize,
    window_secs: u64,
    partial_flag: bool,
    is_scoped: bool,
    collection: Option<&GovernanceCollectionReport>,
) -> serde_json::Value {
    let window_f = window_secs.max(1) as f64;
    let enabled = match collection {
        Some(rep) => rep.is_enabled(),
        None => snapshots.iter().any(|s| s.enabled),
    };
    let partial = partial_flag || collection.is_some_and(|r| r.partial);
    let generated_at_ms = snapshots.iter().map(|s| s.wall_ms).max().unwrap_or(0);
    let tracked_schemas: usize = snapshots.iter().map(|s| s.tracked_schemas).sum();
    let sketch_bytes: usize = snapshots.iter().map(|s| s.sketch_bytes).sum();

    let mut active_by_scope: BTreeMap<u32, u64> = BTreeMap::new();
    let mut overflow_active_total: u64 = 0;
    let mut active_by_metric: BTreeMap<(u32, String), u64> = BTreeMap::new();
    let mut active_by_label: BTreeMap<String, u64> = BTreeMap::new();

    for snap in snapshots {
        for (&sid, &cnt) in &snap.active_by_scope_total {
            *active_by_scope.entry(sid).or_default() += cnt;
        }
        for &cnt in snap.overflow_active_by_scope.values() {
            overflow_active_total += cnt;
        }
        for entry in &snap.active_schemas {
            *active_by_metric
                .entry((entry.scope_id, entry.metric.clone()))
                .or_default() += entry.active_series;
            for lbl in &entry.labels {
                *active_by_label.entry(lbl.clone()).or_default() += entry.active_series;
            }
        }
    }

    // Merge churn counts and sketches across all primary storage nodes BEFORE attributing.
    let mut new_by_scope: BTreeMap<u32, u64> = BTreeMap::new();
    let mut new_by_metric: BTreeMap<(u32, String), (u64, BTreeMap<String, ValueSketch>)> =
        BTreeMap::new();
    let mut scope_label_churn: BTreeMap<(u32, String), (u64, ValueSketch)> = BTreeMap::new();
    let mut global_label_churn: BTreeMap<String, (u64, ValueSketch)> = BTreeMap::new();

    for snap in snapshots {
        for sc in &snap.churn_scopes {
            *new_by_scope.entry(sc.scope_id).or_default() += sc.new_series;
            for m in &sc.metrics {
                let (cnt, lmap) = new_by_metric
                    .entry((sc.scope_id, m.metric.clone()))
                    .or_insert_with(|| (0, BTreeMap::new()));
                *cnt += m.new_series;
                for (lname, sk) in &m.label_values {
                    lmap.entry(lname.clone()).or_default().merge(sk);
                }
            }
            for l in &sc.labels {
                let (sc_cnt, sc_sk) = scope_label_churn
                    .entry((sc.scope_id, l.label.clone()))
                    .or_insert_with(|| (0, ValueSketch::default()));
                *sc_cnt += l.new_series;
                sc_sk.merge(&l.values);

                let (g_cnt, g_sk) = global_label_churn
                    .entry(l.label.clone())
                    .or_insert_with(|| (0, ValueSketch::default()));
                *g_cnt += l.new_series;
                g_sk.merge(&l.values);
            }
        }
    }

    let total_active: u64 = active_by_scope.values().sum();
    let total_new: u64 = new_by_scope.values().sum();

    let scope_name = |sid: u32| -> String {
        scope_names
            .get(&sid)
            .cloned()
            .unwrap_or_else(|| format!("scope-{sid}"))
    };

    // 1. Products (RouteKeys) & Tenants
    let mut all_scopes: BTreeSet<u32> = active_by_scope.keys().copied().collect();
    all_scopes.extend(new_by_scope.keys().copied());

    struct TenantAgg {
        active: u64,
        new: u64,
        products: usize,
    }
    let mut tenants_map: BTreeMap<String, TenantAgg> = BTreeMap::new();
    let mut products: Vec<(u64, u64, String, serde_json::Value)> = Vec::new();

    for sid in all_scopes {
        let product = scope_name(sid);
        let tenant = tenant_of(&product);
        let active = active_by_scope.get(&sid).copied().unwrap_or(0);
        let new = new_by_scope.get(&sid).copied().unwrap_or(0);
        let t = tenants_map.entry(tenant.clone()).or_insert(TenantAgg {
            active: 0,
            new: 0,
            products: 0,
        });
        t.active += active;
        t.new += new;
        t.products += 1;

        let effective = quota_config
            .scopes
            .get(&product)
            .copied()
            .unwrap_or_default()
            .apply(default_limits);
        let util_pct = if effective.max_active_series > 0 {
            round2((active as f64 / effective.max_active_series as f64) * 100.0)
        } else {
            0.0
        };
        products.push((
            active,
            new,
            product.clone(),
            json!({
                "product": product,
                "tenant": tenant,
                "active_series": active,
                "new_series": new,
                "new_series_per_sec": round3(new as f64 / window_f),
                "quota": {
                    "max_active_series": effective.max_active_series,
                    "max_new_series_per_hour": effective.max_new_series_per_hour,
                    "new_series_burst": effective.new_series_burst,
                    "active_utilization_pct": util_pct,
                }
            }),
        ));
    }
    products.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let top_products: Vec<serde_json::Value> = products
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();

    let mut tenants: Vec<(u64, u64, String, serde_json::Value)> = tenants_map
        .into_iter()
        .map(|(tenant, agg)| {
            let effective = quota_config
                .tenants
                .get(&tenant)
                .copied()
                .unwrap_or_default()
                .apply(default_limits);
            (
                agg.active,
                agg.new,
                tenant.clone(),
                json!({
                    "tenant": tenant,
                    "active_series": agg.active,
                    "new_series": agg.new,
                    "new_series_per_sec": round3(agg.new as f64 / window_f),
                    "products": agg.products,
                    "quota": {
                        "max_active_series": effective.max_active_series,
                        "max_new_series_per_hour": effective.max_new_series_per_hour,
                        "new_series_burst": effective.new_series_burst,
                    }
                }),
            )
        })
        .collect();
    tenants.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let top_tenants: Vec<serde_json::Value> = tenants
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();

    // 2. Metrics
    let mut all_metrics: BTreeSet<(u32, String)> = active_by_metric.keys().cloned().collect();
    all_metrics.extend(new_by_metric.keys().cloned());
    let mut metrics: Vec<(u64, u64, String, String, serde_json::Value)> = all_metrics
        .into_iter()
        .map(|(sid, metric)| {
            let product = scope_name(sid);
            let tenant = tenant_of(&product);
            let active = active_by_metric
                .get(&(sid, metric.clone()))
                .copied()
                .unwrap_or(0);
            let new = new_by_metric
                .get(&(sid, metric.clone()))
                .map_or(0, |(c, _)| *c);
            (
                active,
                new,
                product.clone(),
                metric.clone(),
                json!({
                    "metric": metric,
                    "product": product,
                    "tenant": tenant,
                    "active_series": active,
                    "new_series": new,
                    "new_series_per_sec": round3(new as f64 / window_f),
                }),
            )
        })
        .collect();
    metrics.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.3.cmp(&b.3))
    });
    let top_metrics: Vec<serde_json::Value> = metrics
        .into_iter()
        .take(limit)
        .map(|(_, _, _, _, v)| v)
        .collect();

    // 3. Labels
    let mut all_labels: BTreeSet<String> = active_by_label.keys().cloned().collect();
    all_labels.extend(global_label_churn.keys().cloned());
    let mut labels: Vec<(u64, u64, String, serde_json::Value)> = all_labels
        .into_iter()
        .map(|label| {
            let active = active_by_label.get(&label).copied().unwrap_or(0);
            let (new, distinct) = global_label_churn
                .get(&label)
                .map_or((0, 0), |(c, sk)| (*c, sk.estimate()));
            (
                active,
                new,
                label.clone(),
                json!({
                    "label": label,
                    "active_series": active,
                    "new_series": new,
                    "new_series_per_sec": round3(new as f64 / window_f),
                    "distinct_new_values": distinct,
                }),
            )
        })
        .collect();
    labels.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let top_labels: Vec<serde_json::Value> = labels
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();

    // 4. Churn Attribution (W8(c)): attribute new series per (scope, metric) to changing labels
    // with `distinct_new_values > 1` proportional to `excess = distinct_new_values - 1`.
    // Invariant labels (`distinct_new_values <= 1`) receive 0 attributed churn.
    #[derive(Default)]
    struct LabelAttr {
        attributed: u64,
        products: BTreeMap<String, u64>,
        metrics: BTreeMap<String, u64>,
    }
    #[derive(Default)]
    struct ProductLabelAttr {
        attributed: u64,
        metrics: BTreeMap<String, u64>,
    }
    let mut by_label_attr: BTreeMap<String, LabelAttr> = BTreeMap::new();
    let mut by_product_label_attr: BTreeMap<(u32, String), ProductLabelAttr> = BTreeMap::new();
    let mut total_attributed: u64 = 0;

    for ((sid, metric), (m_new, lmap)) in &new_by_metric {
        if *m_new == 0 {
            continue;
        }
        let weights: Vec<(String, u64)> = lmap
            .iter()
            .filter_map(|(lname, sk)| {
                let excess = sk.estimate().saturating_sub(1);
                (excess > 0).then(|| (lname.clone(), excess))
            })
            .collect();
        if weights.is_empty() {
            continue;
        }
        let product = scope_name(*sid);
        for (lname, attributed) in distribute_proportional(*m_new, &weights) {
            if attributed == 0 {
                continue;
            }
            total_attributed += attributed;
            let la = by_label_attr.entry(lname.clone()).or_default();
            la.attributed += attributed;
            *la.products.entry(product.clone()).or_default() += attributed;
            *la.metrics.entry(metric.clone()).or_default() += attributed;

            let pla = by_product_label_attr.entry((*sid, lname)).or_default();
            pla.attributed += attributed;
            *pla.metrics.entry(metric.clone()).or_default() += attributed;
        }
    }

    let top_keys = |map: BTreeMap<String, u64>, max_n: usize| -> Vec<String> {
        let mut items: Vec<(String, u64)> = map.into_iter().collect();
        items.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        items.into_iter().take(max_n).map(|(k, _)| k).collect()
    };

    let share_denom = total_attributed.max(total_new).max(1) as f64;
    let mut attr_by_label: Vec<(u64, u64, String, serde_json::Value)> = by_label_attr
        .into_iter()
        .map(|(label, la)| {
            let (new_with_lbl, distinct) = global_label_churn
                .get(&label)
                .map_or((0, 0), |(c, sk)| (*c, sk.estimate()));
            (
                la.attributed,
                distinct,
                label.clone(),
                json!({
                    "label": label,
                    "attributed_new_series": la.attributed,
                    "attributed_per_sec": round3(la.attributed as f64 / window_f),
                    "churn_share_pct": round2((la.attributed as f64 / share_denom) * 100.0),
                    "distinct_new_values": distinct,
                    "new_series_with_label": new_with_lbl,
                    "top_products": top_keys(la.products, 3),
                    "top_metrics": top_keys(la.metrics, 3),
                }),
            )
        })
        .collect();
    attr_by_label.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let attr_by_label_json: Vec<serde_json::Value> = attr_by_label
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();

    let mut attr_by_product_label: Vec<(u64, u64, String, String, serde_json::Value)> =
        by_product_label_attr
            .into_iter()
            .map(|((sid, label), pla)| {
                let product = scope_name(sid);
                let tenant = tenant_of(&product);
                let scope_new = new_by_scope.get(&sid).copied().unwrap_or(0).max(1) as f64;
                let (new_with_lbl, distinct) = scope_label_churn
                    .get(&(sid, label.clone()))
                    .map_or((0, 0), |(c, sk)| (*c, sk.estimate()));
                (
                    pla.attributed,
                    distinct,
                    product.clone(),
                    label.clone(),
                    json!({
                        "product": product,
                        "tenant": tenant,
                        "label": label,
                        "attributed_new_series": pla.attributed,
                        "attributed_per_sec": round3(pla.attributed as f64 / window_f),
                        "churn_share_pct": round2((pla.attributed as f64 / scope_new) * 100.0),
                        "distinct_new_values": distinct,
                        "new_series_with_label": new_with_lbl,
                        "top_metrics": top_keys(pla.metrics, 3),
                    }),
                )
            })
            .collect();
    attr_by_product_label.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.3.cmp(&b.3))
    });
    let attr_by_product_label_json: Vec<serde_json::Value> = attr_by_product_label
        .into_iter()
        .take(limit)
        .map(|(_, _, _, _, v)| v)
        .collect();

    let mut totals = serde_json::Map::new();
    totals.insert("active_series".to_owned(), json!(total_active));
    totals.insert("new_series_in_window".to_owned(), json!(total_new));
    totals.insert(
        "new_series_per_sec".to_owned(),
        json!(round3(total_new as f64 / window_f)),
    );
    totals.insert("attributed_new_series".to_owned(), json!(total_attributed));
    totals.insert(
        "overflow_active_series".to_owned(),
        json!(overflow_active_total),
    );
    // Tenant-scoped views hide node-global schema table counts and sketch memory footprints.
    if !is_scoped {
        totals.insert("tracked_schemas".to_owned(), json!(tracked_schemas));
        totals.insert("sketch_bytes".to_owned(), json!(sketch_bytes));
    }

    let mut data = serde_json::Map::new();
    data.insert("enabled".to_owned(), json!(enabled));
    data.insert("window_seconds".to_owned(), json!(window_secs));
    data.insert("generated_at_ms".to_owned(), json!(generated_at_ms));
    data.insert("partial".to_owned(), json!(partial));
    if let Some(rep) = collection {
        if !rep.failure_counts.is_empty() {
            data.insert("failure_reasons".to_owned(), json!(rep.failure_counts));
        }
        if rep.active_only_nodes > 0 {
            data.insert(
                "active_only_fallback_nodes".to_owned(),
                json!(rep.active_only_nodes),
            );
        }
    }
    data.insert("totals".to_owned(), serde_json::Value::Object(totals));
    data.insert("top_tenants".to_owned(), json!(top_tenants));
    data.insert("top_products".to_owned(), json!(top_products));
    data.insert("top_metrics".to_owned(), json!(top_metrics));
    data.insert("top_labels".to_owned(), json!(top_labels));
    data.insert(
        "churn_attribution".to_owned(),
        json!({
            "by_label": attr_by_label_json,
            "by_product_label": attr_by_product_label_json,
        }),
    );

    json!({
        "status": "success",
        "data": serde_json::Value::Object(data),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack(pairs: &[(&str, &str)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (k, v) in pairs {
            out.extend_from_slice(k.as_bytes());
            out.push(0xff);
            out.extend_from_slice(v.as_bytes());
            out.push(0xff);
        }
        out
    }

    #[test]
    fn value_sketch_is_exact_up_to_32_and_bounded_hll_above() {
        let mut a = ValueSketch::default();
        let mut b = ValueSketch::default();
        for i in 0..20 {
            a.insert_bytes(format!("val-{i}").as_bytes());
        }
        for i in 10..30 {
            b.insert_bytes(format!("val-{i}").as_bytes());
        }
        assert_eq!(a.estimate(), 20);
        assert_eq!(b.estimate(), 20);
        a.merge(&b);
        assert_eq!(
            a.estimate(),
            30,
            "union of 0..20 and 10..30 must be exact 30"
        );

        let mut big = ValueSketch::default();
        for i in 0..5000 {
            big.insert_bytes(format!("pod-checkout-{i:06}").as_bytes());
        }
        assert!(big.approx_bytes() <= HLL_REGISTERS);
        let est = big.estimate();
        assert!(
            (4000..=6000).contains(&est),
            "HLL p=8 estimate for 5000 distinct values out of expected band: {est}"
        );
    }

    #[test]
    fn churn_attribution_isolates_changing_labels_and_zeros_static_labels() {
        let mut gov = GovernanceState::new(true);
        let mut active_by_scope = FastHashMap::new();
        let now_ms = 1_766_168_000_000i64;
        let pay = ScopeId(2);
        let ord = ScopeId(3);
        let search = ScopeId(4);

        // acme:payments — 1000 series rotating `pod`, static `env="prod"` and `service="checkout"`
        for i in 0..1000 {
            let pod = format!("checkout-7f9b-{i:04}");
            let p = pack(&[
                ("__name__", "http_requests_total"),
                ("env", "prod"),
                ("pod", &pod),
                ("service", "checkout"),
            ]);
            let sid = gov.registry.intern_from_packed(pay, &p);
            gov.registry.add_active(pay, sid, 1);
            gov.churn
                .record_new_series_packed(&mut gov.registry, now_ms, pay, &p);
        }
        active_by_scope.insert(pay, 1000);

        // acme:orders — 400 series co-rotating `pod` and `instance`, static `region="us-east"`
        for i in 0..400 {
            let pod = format!("orders-abc-{i:04}");
            let inst = format!("10.0.{}.{}:8080", i / 256, i % 256);
            let p = pack(&[
                ("__name__", "order_latency_bucket"),
                ("instance", &inst),
                ("pod", &pod),
                ("region", "us-east"),
            ]);
            let sid = gov.registry.intern_from_packed(ord, &p);
            gov.registry.add_active(ord, sid, 1);
            gov.churn
                .record_new_series_packed(&mut gov.registry, now_ms, ord, &p);
        }
        active_by_scope.insert(ord, 400);

        // beta:search — 50 static series created earlier, no new series in last 5m
        for i in 0..50 {
            let q = format!("shard-{i}");
            let p = pack(&[("__name__", "search_qps"), ("shard", &q)]);
            let sid = gov.registry.intern_from_packed(search, &p);
            gov.registry.add_active(search, sid, 1);
        }
        active_by_scope.insert(search, 50);

        let snap = gov.snapshot(now_ms, 900_000, &active_by_scope, None);
        let scope_names = BTreeMap::from([
            (2, "acme:payments".to_owned()),
            (3, "acme:orders".to_owned()),
            (4, "beta:search".to_owned()),
        ]);
        let report = aggregate_cluster_governance(
            &[snap],
            &scope_names,
            &CardinalityConfig::default(),
            QuotaLimits::default(),
            10,
            900,
            false,
        );
        let data = &report["data"];
        assert_eq!(data["totals"]["active_series"], 1450);
        assert_eq!(data["totals"]["new_series_in_window"], 1400);
        assert_eq!(data["totals"]["attributed_new_series"], 1400);

        // Top tenant: acme (1400 active, 1400 new), beta (50 active, 0 new)
        assert_eq!(data["top_tenants"][0]["tenant"], "acme");
        assert_eq!(data["top_tenants"][0]["active_series"], 1400);
        assert_eq!(data["top_tenants"][1]["tenant"], "beta");
        assert_eq!(data["top_tenants"][1]["active_series"], 50);

        // Changing labels: ONLY `pod` and `instance` appear; `env`, `service`, `region` have 0 attribution!
        let by_label = data["churn_attribution"]["by_label"].as_array().unwrap();
        let names: Vec<&str> = by_label
            .iter()
            .map(|e| e["label"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["pod", "instance"]);
        let pod_attr = by_label[0]["attributed_new_series"].as_u64().unwrap();
        let inst_attr = by_label[1]["attributed_new_series"].as_u64().unwrap();
        assert_eq!(pod_attr + inst_attr, 1400);
        assert!((1150..=1250).contains(&pod_attr), "pod={pod_attr}");
        assert!((150..=250).contains(&inst_attr), "instance={inst_attr}");
    }

    #[test]
    fn quota_429_explanation_names_quota_product_and_top_contributors_without_scope_id() {
        let mut gov = GovernanceState::new(true);
        let scope = ScopeId(999);
        let now_ms = 1_766_168_000_000i64;
        let mut batch_storage = Vec::new();
        for i in 0..10 {
            let pod = format!("pay-pod-{i}");
            batch_storage.push(pack(&[
                ("__name__", "payments_total"),
                ("env", "prod"),
                ("pod", &pod),
            ]));
        }
        let refs: Vec<&[u8]> = batch_storage.iter().map(Vec::as_slice).collect();
        let msg = gov.explain_quota_exceeded(
            scope,
            "acme:payments",
            None,
            QuotaDimension::ActiveSeries,
            100,
            110,
            QuotaLimits {
                max_active_series: 100,
                ..QuotaLimits::default()
            },
            None,
            &refs,
            now_ms,
        );
        assert!(msg.contains("active_series"), "{msg}");
        assert!(msg.contains("max_active_series=100"), "{msg}");
        assert!(msg.contains("product \"acme:payments\""), "{msg}");
        assert!(msg.contains("payments_total(10)"), "{msg}");
        assert!(msg.contains("pod(10 vals, 100.0% churn)"), "{msg}");
        assert!(!msg.contains("999"), "must redact raw ScopeId: {msg}");
        assert!(!msg.contains("env("), "static label must not appear: {msg}");
    }

    #[test]
    fn s5_classifies_peer_errors_handles_disabled_symmetrically_and_hides_scoped_globals() {
        use std::io;
        assert_eq!(
            classify_peer_governance_error(&io::Error::other("unknown peer RPC method")),
            PeerGovernanceFailureKind::Unsupported
        );
        assert_eq!(
            classify_peer_governance_error(&io::Error::new(
                io::ErrorKind::TimedOut,
                "peer RPC timed out"
            )),
            PeerGovernanceFailureKind::Timeout
        );
        assert_eq!(
            classify_peer_governance_error(&io::Error::other("peer response exceeds frame limit")),
            PeerGovernanceFailureKind::OversizedResponse
        );
        assert_eq!(
            classify_peer_governance_error(&io::Error::new(
                io::ErrorKind::FileTooLarge,
                "peer request exceeds frame limit"
            )),
            PeerGovernanceFailureKind::OversizedRequest
        );
        assert_eq!(
            classify_peer_governance_error(&io::Error::other("peer busy: lane is full")),
            PeerGovernanceFailureKind::Busy
        );
        assert_eq!(
            classify_peer_governance_error(&io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "peer connection lost"
            )),
            PeerGovernanceFailureKind::Disconnected
        );
        assert_eq!(
            classify_peer_governance_error(&io::Error::new(
                io::ErrorKind::InvalidData,
                "bad json"
            )),
            PeerGovernanceFailureKind::DecodeError
        );
        assert_eq!(
            classify_peer_governance_error(&io::Error::other("something unexpected")),
            PeerGovernanceFailureKind::Unknown
        );

        // All disabled -> enabled=false, partial=false.
        let (_, all_disabled) = GovernanceCollectionReport::from_outcomes(vec![
            PeerGovernanceOutcome::Disabled(NodeGovernanceSnapshot {
                enabled: false,
                ..Default::default()
            }),
            PeerGovernanceOutcome::Disabled(NodeGovernanceSnapshot {
                enabled: false,
                ..Default::default()
            }),
        ]);
        assert!(!all_disabled.is_enabled());
        assert!(!all_disabled.partial);
        assert!(all_disabled.failure_counts.is_empty());

        // Mixed complete + disabled + timeout + join panic -> enabled=true, partial=true, all counted.
        let (snaps, mixed) = GovernanceCollectionReport::from_outcomes(vec![
            PeerGovernanceOutcome::Complete(NodeGovernanceSnapshot {
                enabled: true,
                tracked_schemas: 42,
                sketch_bytes: 8192,
                active_by_scope_total: BTreeMap::from([(2, 10), (3, 99)]),
                ..Default::default()
            }),
            PeerGovernanceOutcome::Disabled(NodeGovernanceSnapshot {
                enabled: false,
                ..Default::default()
            }),
            PeerGovernanceOutcome::Failed {
                cause: PeerGovernanceFailureKind::Timeout,
            },
            PeerGovernanceOutcome::Failed {
                cause: PeerGovernanceFailureKind::JoinError,
            },
        ]);
        assert!(mixed.is_enabled());
        assert!(mixed.partial);
        assert_eq!(
            mixed.failure_counts.get(&PeerGovernanceFailureKind::Disabled),
            Some(&1)
        );
        assert_eq!(
            mixed.failure_counts.get(&PeerGovernanceFailureKind::Timeout),
            Some(&1)
        );
        assert_eq!(
            mixed
                .failure_counts
                .get(&PeerGovernanceFailureKind::JoinError),
            Some(&1)
        );

        // Double-filter scopes on snapshot + scoped aggregation hides global tracked_schemas & sketch_bytes.
        let mut filtered_snaps = snaps;
        let filter = BTreeSet::from([ScopeId(2)]);
        for s in &mut filtered_snaps {
            filter_snapshot_scopes(s, &filter);
        }
        let names = BTreeMap::from([(2, "beta:search".to_owned()), (3, "acme:pay".to_owned())]);
        let scoped = aggregate_cluster_governance_with_report(
            &filtered_snaps,
            &names,
            &CardinalityConfig::default(),
            QuotaLimits::default(),
            10,
            900,
            false,
            true,
            Some(&mixed),
        );
        assert_eq!(scoped["data"]["partial"], true);
        assert_eq!(scoped["data"]["totals"]["active_series"], 10);
        assert!(scoped["data"]["totals"].get("tracked_schemas").is_none());
        assert!(scoped["data"]["totals"].get("sketch_bytes").is_none());
        assert_eq!(scoped["data"]["failure_reasons"]["timeout"], 1);
        assert_eq!(scoped["data"]["failure_reasons"]["join_error"], 1);
        assert!(!scoped.to_string().contains("acme:pay"));
    }

    #[test]
    fn w8_s3_tenant_a_active_flood_cannot_starve_tenant_b_schemas_or_label_names() {
        // 1. Schema table fairness: Tenant A floods >8192 active schemas; Tenant B still succeeds.
        {
            let mut gov = GovernanceState::new(true);
            let tenant_a = ScopeId(10);
            let tenant_b = ScopeId(20);
            for i in 0..9000usize {
                let m = format!("a_metric_{i}");
                let p = pack(&[("__name__", &m), ("env", "prod")]);
                let sid = gov.registry.intern_from_packed(tenant_a, &p);
                gov.registry.add_active(tenant_a, sid, 1);
            }
            for i in 0..100usize {
                let m = format!("b_metric_{i}");
                let p = pack(&[("__name__", &m), ("env", "prod")]);
                let sid = gov.registry.intern_from_packed(tenant_b, &p);
                assert_ne!(
                    sid, 0,
                    "Tenant B schema {i} must not be starved by active Tenant A flood"
                );
                gov.registry.add_active(tenant_b, sid, 1);
            }
        }

        // 2. Label name table fairness: Tenant A floods >4096 unique label names; Tenant B still succeeds.
        {
            let mut gov = GovernanceState::new(true);
            let tenant_a = ScopeId(10);
            let tenant_b = ScopeId(20);
            for i in 0..5000usize {
                let lname = format!("a_lbl_{i}");
                let p = pack(&[("__name__", "a_metric"), (&lname, "v")]);
                let sid = gov.registry.intern_from_packed(tenant_a, &p);
                gov.registry.add_active(tenant_a, sid, 1);
            }
            let p_b = pack(&[("__name__", "b_metric"), ("b_pod", "pod-1")]);
            let sid_b = gov.registry.intern_from_packed(tenant_b, &p_b);
            assert_ne!(
                sid_b, 0,
                "Tenant B must not be starved by Tenant A label-name flood"
            );
            gov.registry.add_active(tenant_b, sid_b, 1);
            let active = FastHashMap::from([(tenant_b, 1u64)]);
            let snap = gov.snapshot(1_766_168_000_000, 900_000, &active, Some(&BTreeSet::from([tenant_b])));
            assert_eq!(snap.active_schemas.len(), 1);
            assert_eq!(snap.active_schemas[0].labels, vec!["b_pod".to_owned()]);
        }
    }

    #[test]
    fn w8_s3_zero_ref_recycling_reclaims_expired_schemas_and_prevents_old_id_rebinding() {
        let mut gov = GovernanceState::new(true);
        let tenant_a = ScopeId(10);
        let tenant_b = ScopeId(20);
        let mut old_ids = Vec::new();
        for i in 0..4500usize {
            let m = format!("ephemeral_a_{i}");
            let p = pack(&[("__name__", &m), ("pod", "p1")]);
            let sid = gov.registry.intern_from_packed(tenant_a, &p);
            if sid != 0 {
                gov.registry.add_active(tenant_a, sid, 1);
                old_ids.push(sid);
            }
        }
        assert!(!old_ids.is_empty());
        // Expire all of Tenant A's active series.
        for &sid in &old_ids {
            gov.registry.sub_active(tenant_a, sid, 1);
        }
        let old_set: BTreeSet<u32> = old_ids.iter().copied().collect();

        // After expiration, Tenant A can intern a fresh wave of schemas via zero-ref recycling,
        // and Tenant B never receives a recycled old schema ID from Tenant A.
        let mut fresh_a_ok = 0usize;
        for i in 0..4000usize {
            let m = format!("fresh_a_{i}");
            let p = pack(&[("__name__", &m), ("pod", "p2")]);
            let sid = gov.registry.intern_from_packed(tenant_a, &p);
            if sid != 0 {
                assert!(
                    !old_set.contains(&sid),
                    "expired schema ID {sid} must never be reused"
                );
                gov.registry.add_active(tenant_a, sid, 1);
                fresh_a_ok += 1;
            }
        }
        assert!(
            fresh_a_ok >= 3500,
            "zero-ref recycling must reclaim expired slots; only got {fresh_a_ok}"
        );

        let pb = pack(&[("__name__", "b_fresh"), ("pod", "pb")]);
        let sid_b = gov.registry.intern_from_packed(tenant_b, &pb);
        assert_ne!(sid_b, 0);
        assert!(
            !old_set.contains(&sid_b),
            "Tenant B must never be bound to Tenant A's recycled schema ID {sid_b}"
        );
    }

    #[test]
    fn w8_s3_whole_row_precheck_rolls_back_on_label_name_exhaustion() {
        let mut gov = GovernanceState::new(true);
        let tenant_a = ScopeId(10);
        // Fill Tenant A's label-name share until exactly 1 new label name slot remains.
        let mut inserted = 0usize;
        for i in 0..5000usize {
            let lname = format!("fill_{i}");
            let p = pack(&[("__name__", "m"), (&lname, "v")]);
            let sid = gov.registry.intern_from_packed(tenant_a, &p);
            if sid == 0 {
                break;
            }
            gov.registry.add_active(tenant_a, sid, 1);
            inserted += 1;
        }
        assert!(inserted > 0);
        // Expire the very last schema so at least 1 label name slot can be reclaimed,
        // then test a 2-new-label row: it must fail atomically (return 0) and NOT leak partial labels.
        let last_name = format!("fill_{}", inserted - 1);
        let p_last = pack(&[("__name__", "m"), (&last_name, "v")]);
        let last_sid = gov.registry.intern_from_packed(tenant_a, &p_last);
        gov.registry.sub_active(tenant_a, last_sid, 1);

        let p_two = pack(&[
            ("__name__", "two_new"),
            ("brand_new_lbl_1", "v1"),
            ("brand_new_lbl_2", "v2"),
        ]);
        assert_eq!(
            gov.registry.intern_from_packed(tenant_a, &p_two),
            0,
            "row needing 2 label names when only 1 slot exists must overflow cleanly (0), never store partial labels"
        );
        // Because the failed 2-label row rolled back atomically, a 1-label row still fits!
        let p_one = pack(&[("__name__", "one_new"), ("brand_new_lbl_only", "v1")]);
        assert_ne!(
            gov.registry.intern_from_packed(tenant_a, &p_one),
            0,
            "failed row must not have leaked brand_new_lbl_1 into the label-name table"
        );
    }

    #[test]
    fn w8_s3_removes_24_and_64_truncation_and_separates_real_other_metric_from_overflow() {
        let mut gov = GovernanceState::new(true);
        let scope = ScopeId(42);
        let now_ms = 1_766_168_000_000i64;

        // 1. 70 labels on one metric, changing at indices 25, 30, and 68 (0-indexed among non-name labels).
        for run in 0..10usize {
            let mut pairs: Vec<(String, String)> = vec![("__name__".to_owned(), "wide_metric".to_owned())];
            for l in 0..70usize {
                let key = format!("k_{l:03}");
                let val = if l == 25 || l == 30 || l == 68 {
                    format!("v_{run}")
                } else {
                    "static".to_owned()
                };
                pairs.push((key, val));
            }
            let refs: Vec<(&str, &str)> = pairs
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let p = pack(&refs);
            let sid = gov.registry.intern_from_packed(scope, &p);
            assert_ne!(sid, 0);
            gov.registry.add_active(scope, sid, 1);
            gov.churn
                .record_new_series_packed(&mut gov.registry, now_ms, scope, &p);
        }

        let active = FastHashMap::from([(scope, 10u64)]);
        let snap = gov.snapshot(now_ms, 900_000, &active, None);
        assert_eq!(snap.active_schemas.len(), 1);
        assert_eq!(
            snap.active_schemas[0].labels.len(),
            70,
            "must not truncate schema labels at 64"
        );
        let scope_churn = snap
            .churn_scopes
            .iter()
            .find(|s| s.scope_id == scope.0)
            .unwrap();
        let wide_metric = scope_churn
            .metrics
            .iter()
            .find(|m| m.metric == "wide_metric")
            .unwrap();
        for expected in ["k_025", "k_030", "k_068"] {
            assert!(
                wide_metric.label_values.contains_key(expected),
                "missing high-index label {expected} in metric churn (24/64 truncation still active)"
            );
            assert!(
                scope_churn.labels.iter().any(|l| l.label == expected),
                "missing high-index label {expected} in scope churn"
            );
        }

        // 2. Real metric literally named "__other__" must not be merged with overflow metrics (>128 metrics).
        let scope2 = ScopeId(43);
        let real_other = pack(&[("__name__", "__other__"), ("pod", "real-1")]);
        gov.churn
            .record_new_series_packed(&mut gov.registry, now_ms, scope2, &real_other);
        for m in 0..140usize {
            let mname = format!("m_{m:03}");
            let p = pack(&[("__name__", &mname), ("pod", "overflow-pod")]);
            gov.churn
                .record_new_series_packed(&mut gov.registry, now_ms, scope2, &p);
        }
        let snap2 = gov.snapshot(now_ms, 900_000, &FastHashMap::new(), Some(&BTreeSet::from([scope2])));
        let sc2 = snap2
            .churn_scopes
            .iter()
            .find(|s| s.scope_id == scope2.0)
            .unwrap();
        let real_entry = sc2
            .metrics
            .iter()
            .find(|m| m.metric == "__other__")
            .expect("real __other__ metric must be tracked distinctly");
        assert_eq!(
            real_entry.new_series, 1,
            "overflow metrics must not be merged into real metric named \"__other__\""
        );
    }
}

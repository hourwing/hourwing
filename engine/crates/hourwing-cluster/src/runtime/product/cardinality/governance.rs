// SPDX-License-Identifier: Apache-2.0
//! Bounded-memory user-visible churn governance (W8):
//! - Zero-padding schema active-series accounting (`SchemaRegistry`)
//! - Rolling 1-minute windowed new-series rate & `Exact32 -> HLL256` changing-label attribution
//! - Tenant-scoped HTTP 429 contributor explanation
//! - Cluster-wide snapshot serialization & aggregation across primaries

use super::{CardinalityConfig, FastHashMap};
use hourwing_router::{QuotaDimension, QuotaLimits, RouteKey};
use hourwing_tablet_contract::series::ReplicaSeriesDirectory;
use hourwing_tablet_contract::{CanonicalLabel, ScopeId, SeriesId, TabletId};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) const DEFAULT_GOVERNANCE_WINDOW_SECS: u64 = 900;
pub(crate) const MIN_GOVERNANCE_WINDOW_SECS: u64 = 60;
pub(crate) const MAX_GOVERNANCE_WINDOW_SECS: u64 = 3600;
pub(crate) const MAX_GOVERNANCE_LIMIT: usize = 100;

pub(crate) const GOVERNANCE_PAGE_BYTES: usize = 64 * 1024;
const DEFAULT_PROCESS_MEMORY_TARGET_BYTES: usize = 4usize * 1024 * 1024 * 1024;
const MAX_NODE_GOVERNANCE_BUDGET_BYTES: usize = 256 * 1024 * 1024;
const MAX_PRODUCT_GOVERNANCE_BUDGET_BYTES: usize = 96 * 1024 * 1024;

const CHURN_BUCKET_MS: i64 = 60_000;
const MAX_CHURN_BUCKETS: i64 = 60;
const MAX_LABEL_NAMES: usize = 4096;
const MAX_SINGLE_TENANT_LABELS: usize = MAX_LABEL_NAMES / 2;
const MAX_SCHEMAS: usize = 8192;
const MAX_SINGLE_TENANT_SCHEMAS: usize = MAX_SCHEMAS / 2;
const MAX_CHURN_METRICS_PER_SCOPE_BUCKET: usize = 128;
const MAX_CONTRACT_LABELS: usize = 512;
const MAX_STACK_LABELS: usize = 64;
const EXACT_SKETCH_CAP: usize = 32;
const HLL_REGISTERS: usize = 256;
const UNKNOWN_METRIC: &str = "__unknown__";

/// Inline-first bounded label buffer: zero heap allocations for <= 64 labels,
/// spills cleanly up to the contract ceiling (`MAX_CONTRACT_LABELS = 512`) without truncating.
enum LabelScratch<T: Copy> {
    Inline {
        buf: [T; MAX_STACK_LABELS],
        len: usize,
    },
    Heap(Vec<T>),
}

impl<T: Copy> LabelScratch<T> {
    #[inline]
    fn new(default_elem: T) -> Self {
        Self::Inline {
            buf: [default_elem; MAX_STACK_LABELS],
            len: 0,
        }
    }

    #[inline]
    fn push(&mut self, item: T) -> bool {
        match self {
            Self::Inline { buf, len } => {
                if *len < MAX_STACK_LABELS {
                    buf[*len] = item;
                    *len += 1;
                    true
                } else {
                    let mut vec = Vec::with_capacity(MAX_STACK_LABELS * 2);
                    vec.extend_from_slice(&buf[..*len]);
                    vec.push(item);
                    *self = Self::Heap(vec);
                    true
                }
            }
            Self::Heap(vec) => {
                if vec.len() >= MAX_CONTRACT_LABELS {
                    return false;
                }
                vec.push(item);
                true
            }
        }
    }

    #[inline]
    fn as_slice(&self) -> &[T] {
        match self {
            Self::Inline { buf, len } => &buf[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [T] {
        match self {
            Self::Inline { buf, len } => &mut buf[..*len],
            Self::Heap(vec) => vec.as_mut_slice(),
        }
    }
}

/// Distinguishes real user metric names (even literally named `"__other__"`) from internal bucket overflow.
#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum MetricKey {
    Named(Box<str>),
    Overflow,
}

/// Isolation unit for schema and label-name table fairness (authorized tenant namespace,
/// or isolated per-scope pool when route metadata is not yet available during recovery).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum TenantQuotaKey {
    Namespace(Box<str>),
    UnmappedScope(ScopeId),
}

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

/// Zero-allocation raw-byte iterator over `name 0xFF value 0xFF ...` packed canonical labels.
/// Uses direct `position(|&b| b == 0xff)` (auto-vectorizable, zero indirect fn-pointer calls).
pub(crate) struct PackedLabelBytesIter<'a> {
    rest: &'a [u8],
}

impl<'a> PackedLabelBytesIter<'a> {
    #[inline]
    pub(crate) fn new(packed: &'a [u8]) -> Self {
        Self { rest: packed }
    }
}

impl<'a> Iterator for PackedLabelBytesIter<'a> {
    type Item = (&'a [u8], &'a [u8]);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let k_end = self.rest.iter().position(|&b| b == 0xff)?;
        let k = &self.rest[..k_end];
        let after_k = &self.rest[k_end + 1..];
        let v_end = after_k.iter().position(|&b| b == 0xff)?;
        let v = &after_k[..v_end];
        self.rest = &after_k[v_end + 1..];
        Some((k, v))
    }
}

/// Zero-allocation UTF-8 iterator over `name 0xFF value 0xFF ...` packed canonical labels.
pub(crate) struct PackedLabelsIter<'a> {
    inner: PackedLabelBytesIter<'a>,
}

impl<'a> PackedLabelsIter<'a> {
    #[inline]
    pub(crate) fn new(packed: &'a [u8]) -> Self {
        Self {
            inner: PackedLabelBytesIter::new(packed),
        }
    }
}

impl<'a> Iterator for PackedLabelsIter<'a> {
    type Item = (&'a str, &'a str);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let (k, v) = self.inner.next()?;
            if let (Ok(name), Ok(value)) = (std::str::from_utf8(k), std::str::from_utf8(v)) {
                return Some((name, value));
            }
        }
    }
}

#[derive(Clone, Debug)]
struct LabelNameEntry {
    name: Box<str>,
    owner: TenantQuotaKey,
    schema_refs: u32,
    churn_refs: u32,
    snapshot_refs: u32,
    last_touched_seq: u64,
}

impl LabelNameEntry {
    #[inline]
    fn is_zero_ref(&self) -> bool {
        self.schema_refs == 0 && self.churn_refs == 0 && self.snapshot_refs == 0
    }
}

#[derive(Clone, Debug)]
struct SeriesSchema {
    scope: ScopeId,
    owner: TenantQuotaKey,
    metric: Box<str>,
    /// Monotonic interned label name IDs (excluding `__name__`), sorted ascending.
    label_ids: Box<[u32]>,
    hash: u64,
    active_series: u64,
    pending_refs: u32,
    last_touched_seq: u64,
}

impl SeriesSchema {
    #[inline]
    fn is_recyclable(&self) -> bool {
        self.active_series == 0 && self.pending_refs == 0
    }
}

/// Tenant-fair bounded intern table mapping `(scope, __name__, sorted_label_names)` to
/// monotonic, non-reused `u32` IDs with zero-reference recycling and atomic row precheck.
pub(crate) struct SchemaRegistry {
    scope_tenants: FastHashMap<ScopeId, Box<str>>,
    known_tenants: BTreeSet<TenantQuotaKey>,
    next_label_id: u32,
    label_names: FastHashMap<u32, LabelNameEntry>,
    label_name_ids: FastHashMap<Box<str>, u32>,
    live_labels_by_tenant: FastHashMap<TenantQuotaKey, usize>,
    next_schema_id: u32,
    schemas: FastHashMap<u32, SeriesSchema>,
    schema_buckets: FastHashMap<u64, Vec<u32>>,
    live_schemas_by_tenant: FastHashMap<TenantQuotaKey, usize>,
    zero_ref_schemas: usize,
    touch_seq: u64,
    recycle_epoch: u64,
    overflow_active_by_scope: FastHashMap<ScopeId, u64>,
}

impl Default for SchemaRegistry {
    fn default() -> Self {
        Self {
            scope_tenants: FastHashMap::new(),
            known_tenants: BTreeSet::new(),
            next_label_id: 1,
            label_names: FastHashMap::new(),
            label_name_ids: FastHashMap::new(),
            live_labels_by_tenant: FastHashMap::new(),
            next_schema_id: 1,
            schemas: FastHashMap::new(),
            schema_buckets: FastHashMap::new(),
            live_schemas_by_tenant: FastHashMap::new(),
            zero_ref_schemas: 0,
            touch_seq: 0,
            recycle_epoch: 0,
            overflow_active_by_scope: FastHashMap::new(),
        }
    }
}

impl SchemaRegistry {
    /// Associates a `ScopeId` with its authorized tenant namespace so all products of the same
    /// tenant share a single fair namespace quota instead of bypassing per-tenant caps.
    pub(crate) fn register_scope_tenant(&mut self, scope: ScopeId, tenant: &str) {
        if self
            .scope_tenants
            .get(&scope)
            .is_some_and(|existing| existing.as_ref() == tenant)
        {
            return;
        }
        let ns: Box<str> = tenant.into();
        self.scope_tenants.insert(scope, ns.clone());
        self.known_tenants.insert(TenantQuotaKey::Namespace(ns));
    }

    fn tenant_key(&mut self, scope: ScopeId) -> TenantQuotaKey {
        let key = match self.scope_tenants.get(&scope) {
            Some(ns) => TenantQuotaKey::Namespace(ns.clone()),
            None => TenantQuotaKey::UnmappedScope(scope),
        };
        if !self.known_tenants.contains(&key) {
            self.known_tenants.insert(key.clone());
        }
        key
    }

    #[inline]
    fn next_seq(&mut self) -> u64 {
        self.touch_seq = self.touch_seq.wrapping_add(1);
        self.touch_seq
    }

    fn can_allocate_slots(
        known_tenants: &BTreeSet<TenantQuotaKey>,
        used_by_tenant: &FastHashMap<TenantQuotaKey, usize>,
        total_used: usize,
        owner: &TenantQuotaKey,
        need: usize,
        global_max: usize,
        single_tenant_max: usize,
    ) -> bool {
        if need == 0 {
            return true;
        }
        let owner_used = used_by_tenant.get(owner).copied().unwrap_or(0);
        if owner_used.saturating_add(need) > single_tenant_max {
            return false;
        }
        if total_used.saturating_add(need) > global_max {
            return false;
        }
        let k = known_tenants.len().max(2);
        let reserve = (global_max / k).max(1);
        if owner_used.saturating_add(need) <= reserve {
            return true;
        }
        let mut other_unmet_reserve = 0usize;
        for tenant in known_tenants {
            if tenant == owner {
                continue;
            }
            let used = used_by_tenant.get(tenant).copied().unwrap_or(0);
            other_unmet_reserve = other_unmet_reserve.saturating_add(reserve.saturating_sub(used));
        }
        let newcomer_reserve = if known_tenants.len() <= 1 {
            global_max / 2
        } else if known_tenants.len() < 16 {
            (global_max / (known_tenants.len() + 1)).min(global_max / 16)
        } else {
            0
        };
        total_used
            .saturating_add(need)
            .saturating_add(other_unmet_reserve)
            .saturating_add(newcomer_reserve)
            <= global_max
    }

    /// Reclaims up to `max_reclaim` zero-reference schemas and label names without ever reusing
    /// old numeric IDs, preventing stale stamps or snapshots from misbinding to a new tenant.
    pub(crate) fn recycle_zero_ref(&mut self, max_reclaim: usize) -> usize {
        if max_reclaim == 0 {
            return 0;
        }
        let mut reclaimed = 0usize;
        if self.zero_ref_schemas > 0 {
            let mut candidates: Vec<(u64, u32)> = self
                .schemas
                .iter()
                .filter(|(_, s)| s.is_recyclable())
                .map(|(&sid, s)| (s.last_touched_seq, sid))
                .collect();
            candidates.sort_unstable_by_key(|&(seq, sid)| (seq, sid));
            for (_, sid) in candidates.into_iter().take(max_reclaim) {
                if let Some(removed) = self.schemas.remove(&sid) {
                    self.zero_ref_schemas = self.zero_ref_schemas.saturating_sub(1);
                    if let hashbrown::hash_map::Entry::Occupied(mut b) =
                        self.schema_buckets.entry(removed.hash)
                    {
                        b.get_mut().retain(|&id| id != sid);
                        if b.get().is_empty() {
                            b.remove();
                        }
                    }
                    if let hashbrown::hash_map::Entry::Occupied(mut cnt) =
                        self.live_schemas_by_tenant.entry(removed.owner)
                    {
                        let next = cnt.get().saturating_sub(1);
                        if next == 0 {
                            cnt.remove();
                        } else {
                            *cnt.get_mut() = next;
                        }
                    }
                    for &lid in &removed.label_ids {
                        if let Some(entry) = self.label_names.get_mut(&lid) {
                            entry.schema_refs = entry.schema_refs.saturating_sub(1);
                        }
                    }
                    reclaimed += 1;
                }
            }
        }

        // Reclaim zero-reference label names (only those not referenced by any schema, churn bucket, or snapshot).
        let mut lbl_candidates: Vec<(u64, u32)> = self
            .label_names
            .iter()
            .filter(|(_, entry)| entry.is_zero_ref())
            .map(|(&lid, entry)| (entry.last_touched_seq, lid))
            .collect();
        lbl_candidates.sort_unstable_by_key(|&(seq, lid)| (seq, lid));
        for (_, lid) in lbl_candidates.into_iter().take(max_reclaim) {
            if let Some(removed) = self.label_names.remove(&lid) {
                self.label_name_ids.remove(removed.name.as_ref());
                if let hashbrown::hash_map::Entry::Occupied(mut cnt) =
                    self.live_labels_by_tenant.entry(removed.owner)
                {
                    let next = cnt.get().saturating_sub(1);
                    if next == 0 {
                        cnt.remove();
                    } else {
                        *cnt.get_mut() = next;
                    }
                }
                reclaimed += 1;
            }
        }
        if reclaimed > 0 {
            self.recycle_epoch = self.recycle_epoch.wrapping_add(1);
        }
        reclaimed
    }

    fn ensure_label_capacity(&mut self, owner: &TenantQuotaKey, need: usize) -> bool {
        if Self::can_allocate_slots(
            &self.known_tenants,
            &self.live_labels_by_tenant,
            self.label_names.len(),
            owner,
            need,
            MAX_LABEL_NAMES,
            MAX_SINGLE_TENANT_LABELS,
        ) {
            return true;
        }
        self.recycle_zero_ref(need.max(64));
        Self::can_allocate_slots(
            &self.known_tenants,
            &self.live_labels_by_tenant,
            self.label_names.len(),
            owner,
            need,
            MAX_LABEL_NAMES,
            MAX_SINGLE_TENANT_LABELS,
        )
    }

    fn ensure_schema_capacity(&mut self, owner: &TenantQuotaKey) -> bool {
        if Self::can_allocate_slots(
            &self.known_tenants,
            &self.live_schemas_by_tenant,
            self.schemas.len(),
            owner,
            1,
            MAX_SCHEMAS,
            MAX_SINGLE_TENANT_SCHEMAS,
        ) {
            return true;
        }
        self.recycle_zero_ref(64);
        Self::can_allocate_slots(
            &self.known_tenants,
            &self.live_schemas_by_tenant,
            self.schemas.len(),
            owner,
            1,
            MAX_SCHEMAS,
            MAX_SINGLE_TENANT_SCHEMAS,
        )
    }

    fn intern_label_name_unchecked(&mut self, owner: &TenantQuotaKey, name: &str) -> Option<u32> {
        let seq = self.next_seq();
        if let Some(&id) = self.label_name_ids.get(name) {
            if let Some(entry) = self.label_names.get_mut(&id) {
                entry.last_touched_seq = seq;
            }
            return Some(id);
        }
        let id = self.next_label_id;
        let next = id.checked_add(1)?;
        self.next_label_id = next;
        let owned: Box<str> = name.into();
        self.label_name_ids.insert(owned.clone(), id);
        self.label_names.insert(
            id,
            LabelNameEntry {
                name: owned,
                owner: owner.clone(),
                schema_refs: 0,
                churn_refs: 0,
                snapshot_refs: 0,
                last_touched_seq: seq,
            },
        );
        *self.live_labels_by_tenant.entry(owner.clone()).or_default() += 1;
        Some(id)
    }

    #[inline]
    fn intern_label_name_for_scope(&mut self, scope: ScopeId, name: &str) -> Option<u32> {
        if let Some(&id) = self.label_name_ids.get(name) {
            return Some(id);
        }
        let owner = self.tenant_key(scope);
        if !self.ensure_label_capacity(&owner, 1) {
            return None;
        }
        self.intern_label_name_unchecked(&owner, name)
    }

    #[inline]
    fn inc_churn_ref(&mut self, lid: u32) {
        if let Some(entry) = self.label_names.get_mut(&lid) {
            entry.churn_refs = entry.churn_refs.saturating_add(1);
        }
    }

    #[inline]
    fn dec_churn_ref(&mut self, lid: u32) {
        if let Some(entry) = self.label_names.get_mut(&lid) {
            entry.churn_refs = entry.churn_refs.saturating_sub(1);
        }
    }

    #[inline]
    pub(crate) fn label_name(&self, id: u32) -> Option<&str> {
        self.label_names.get(&id).map(|e| e.name.as_ref())
    }

    fn schema_hash(scope: ScopeId, metric: &str, label_ids: &[u32]) -> u64 {
        let mut h = deterministic_hash64(metric.as_bytes())
            ^ (u64::from(scope.0).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        for &id in label_ids {
            h = h.rotate_left(13) ^ u64::from(id).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        }
        h
    }

    #[inline]
    fn lookup_existing_schema(
        &self,
        scope: ScopeId,
        metric: &str,
        label_ids: &[u32],
        hash: u64,
    ) -> Option<u32> {
        self.schema_buckets.get(&hash).and_then(|candidates| {
            candidates.iter().copied().find(|&sid| {
                self.schemas.get(&sid).is_some_and(|s| {
                    s.scope == scope
                        && s.metric.as_ref() == metric
                        && s.label_ids.as_ref() == label_ids
                })
            })
        })
    }

    /// Atomic whole-row intern: prechecks all missing label names and schema quota BEFORE
    /// mutating either table. On overflow, returns `0` with zero partial labels or orphan interns.
    fn intern_row<'a, I>(&mut self, scope: ScopeId, pairs: I) -> u32
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        let mut metric = UNKNOWN_METRIC;
        let mut names: LabelScratch<&'a str> = LabelScratch::new("");
        for (name, value) in pairs {
            if name == "__name__" {
                metric = value;
            } else if !names.push(name) {
                return 0;
            }
        }
        names.as_mut_slice().sort_unstable();
        let sorted_names = names.as_slice();

        // Count distinct brand-new label names required by this row without mutating state.
        let mut needed_new_labels = 0usize;
        let mut existing_ids: LabelScratch<u32> = LabelScratch::new(0);
        let mut prev: Option<&str> = None;
        for &name in sorted_names {
            if prev == Some(name) {
                continue;
            }
            prev = Some(name);
            if let Some(&id) = self.label_name_ids.get(name) {
                let _ = existing_ids.push(id);
            } else {
                needed_new_labels += 1;
            }
        }

        // Fast path: all label names already exist -> check if schema already exists first.
        if needed_new_labels == 0 {
            let ids_slice = existing_ids.as_mut_slice();
            ids_slice.sort_unstable();
            let hash = Self::schema_hash(scope, metric, ids_slice);
            if let Some(sid) = self.lookup_existing_schema(scope, metric, ids_slice, hash) {
                return sid;
            }
        }

        let owner = self.tenant_key(scope);
        // Atomic precheck: BOTH new label names AND the new schema slot must fit, or we abort with 0.
        if needed_new_labels > 0 && !self.ensure_label_capacity(&owner, needed_new_labels) {
            return 0;
        }
        if !self.ensure_schema_capacity(&owner) {
            return 0;
        }
        // Re-verify after potential recycling in case schema capacity check recycled label names too.
        if needed_new_labels > 0 && !self.ensure_label_capacity(&owner, needed_new_labels) {
            return 0;
        }

        let Some(sid) = self.next_schema_id.checked_add(1).map(|next| {
            let cur = self.next_schema_id;
            self.next_schema_id = next;
            cur
        }) else {
            return 0;
        };

        let mut final_ids: LabelScratch<u32> = LabelScratch::new(0);
        let mut prev_name: Option<&str> = None;
        for &name in sorted_names {
            if prev_name == Some(name) {
                continue;
            }
            prev_name = Some(name);
            let Some(lid) = self.intern_label_name_unchecked(&owner, name) else {
                return 0;
            };
            let _ = final_ids.push(lid);
        }
        final_ids.as_mut_slice().sort_unstable();
        let ids_slice = final_ids.as_slice();
        for &lid in ids_slice {
            if let Some(entry) = self.label_names.get_mut(&lid) {
                entry.schema_refs = entry.schema_refs.saturating_add(1);
            }
        }
        let hash = Self::schema_hash(scope, metric, ids_slice);
        let seq = self.next_seq();
        self.schemas.insert(
            sid,
            SeriesSchema {
                scope,
                owner: owner.clone(),
                metric: metric.into(),
                label_ids: ids_slice.into(),
                hash,
                active_series: 0,
                pending_refs: 0,
                last_touched_seq: seq,
            },
        );
        self.zero_ref_schemas += 1;
        self.schema_buckets.entry(hash).or_default().push(sid);
        *self.live_schemas_by_tenant.entry(owner).or_default() += 1;
        sid
    }

    pub(crate) fn intern_from_packed(&mut self, scope: ScopeId, packed: &[u8]) -> u32 {
        self.intern_row(scope, PackedLabelsIter::new(packed))
    }

    pub(crate) fn intern_from_labels(&mut self, scope: ScopeId, labels: &[CanonicalLabel]) -> u32 {
        self.intern_row(
            scope,
            labels.iter().map(|l| (l.name.as_str(), l.value.as_str())),
        )
    }

    /// Interns a schema from pre-extracted metric name and non-`__name__` label names
    /// (used by off-lock S6 background schema backfill without allocating label values).
    pub(crate) fn intern_metric_and_label_names(
        &mut self,
        scope: ScopeId,
        metric: &str,
        label_names: &[Box<str>],
    ) -> u32 {
        self.intern_row(
            scope,
            std::iter::once(("__name__", metric))
                .chain(label_names.iter().map(|name| (name.as_ref(), ""))),
        )
    }

    #[inline]
    pub(crate) fn add_active(&mut self, scope: ScopeId, schema_id: u32, delta: u64) {
        if delta == 0 {
            return;
        }
        if schema_id == 0 {
            *self.overflow_active_by_scope.entry(scope).or_default() += delta;
            return;
        }
        let seq = self.next_seq();
        if let Some(schema) = self.schemas.get_mut(&schema_id) {
            let was_recyclable = schema.is_recyclable();
            schema.active_series = schema.active_series.saturating_add(delta);
            schema.last_touched_seq = seq;
            if was_recyclable && !schema.is_recyclable() {
                self.zero_ref_schemas = self.zero_ref_schemas.saturating_sub(1);
            }
        } else {
            // Stale/recycled schema ID falls back safely to overflow without ever misbinding.
            *self.overflow_active_by_scope.entry(scope).or_default() += delta;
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
            return;
        }
        let became_recyclable = if let Some(schema) = self.schemas.get_mut(&schema_id) {
            let was_recyclable = schema.is_recyclable();
            schema.active_series = schema.active_series.saturating_sub(delta);
            !was_recyclable && schema.is_recyclable()
        } else {
            false
        };
        if became_recyclable {
            self.zero_ref_schemas += 1;
            if self.zero_ref_schemas >= 64 {
                self.recycle_zero_ref(64);
            }
        }
    }

    #[inline]
    pub(crate) fn tracked_schemas(&self) -> usize {
        self.schemas.len()
    }
}

const SMALL_LABEL_MAP_CAP: usize = 64;

/// Inline-first label-ID map: O(1) positional-hint lookup with zero hashing for <= 64 labels,
/// spilling transparently to `FastHashMap<u32, V>` for wide metrics (> 64 labels).
enum LabelIdMap<V> {
    Small(Vec<(u32, V)>),
    Large(FastHashMap<u32, V>),
}

impl<V> Default for LabelIdMap<V> {
    #[inline]
    fn default() -> Self {
        Self::Small(Vec::new())
    }
}

impl<V> LabelIdMap<V> {
    #[inline]
    fn with_capacity(cap: usize) -> Self {
        if cap <= SMALL_LABEL_MAP_CAP {
            Self::Small(Vec::with_capacity(cap))
        } else {
            Self::Large(FastHashMap::with_capacity(cap))
        }
    }

    #[inline]
    fn get_mut_hint(&mut self, key: u32, hint: usize) -> Option<&mut V> {
        match self {
            Self::Small(vec) => {
                if vec.get(hint).is_some_and(|(k, _)| *k == key) {
                    return Some(&mut vec[hint].1);
                }
                for (k, v) in vec.iter_mut() {
                    if *k == key {
                        return Some(v);
                    }
                }
                None
            }
            Self::Large(map) => map.get_mut(&key),
        }
    }

    fn insert(&mut self, key: u32, value: V) {
        match self {
            Self::Small(vec) => {
                for (k, v) in vec.iter_mut() {
                    if *k == key {
                        *v = value;
                        return;
                    }
                }
                if vec.len() < SMALL_LABEL_MAP_CAP {
                    vec.push((key, value));
                    return;
                }
                let mut map = FastHashMap::with_capacity(vec.len() * 2);
                for (k, v) in std::mem::take(vec) {
                    map.insert(k, v);
                }
                map.insert(key, value);
                *self = Self::Large(map);
            }
            Self::Large(map) => {
                map.insert(key, value);
            }
        }
    }

    fn allocation_size(&self) -> usize {
        match self {
            Self::Small(vec) => vec.capacity() * size_of::<(u32, V)>(),
            Self::Large(map) => map.allocation_size(),
        }
    }

    fn for_each(&self, mut f: impl FnMut(u32, &V)) {
        match self {
            Self::Small(vec) => {
                for (k, v) in vec {
                    f(*k, v);
                }
            }
            Self::Large(map) => {
                for (&k, v) in map {
                    f(k, v);
                }
            }
        }
    }

    fn try_for_each<E>(&self, mut f: impl FnMut(u32, &V) -> Result<(), E>) -> Result<(), E> {
        match self {
            Self::Small(vec) => {
                for (k, v) in vec {
                    f(*k, v)?;
                }
            }
            Self::Large(map) => {
                for (&k, v) in map {
                    f(k, v)?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct MetricChurnBucket {
    new_series: u64,
    label_values: LabelIdMap<ValueSketch>,
}

#[derive(Default)]
struct LabelChurnBucket {
    new_series: u64,
    values: ValueSketch,
}

#[derive(Default)]
pub(crate) struct ScopeChurnBucket {
    new_series: u64,
    overflow_new_series: u64,
    named_metrics: Vec<(Box<str>, MetricChurnBucket)>,
    named_metric_index: FastHashMap<Box<str>, usize>,
    overflow_metric: Option<MetricChurnBucket>,
    by_label: LabelIdMap<LabelChurnBucket>,
}

#[derive(Default)]
struct ChurnBucket {
    by_scope: FastHashMap<ScopeId, ScopeChurnBucket>,
}

#[derive(Default)]
pub(crate) struct ChurnWindowTracker {
    buckets: BTreeMap<i64, ChurnBucket>,
    /// Latest minute bucket where a scope dropped any label due to label-table or contract cap.
    label_overflow_minute: FastHashMap<ScopeId, i64>,
    prune_epoch: u64,
}

impl ChurnWindowTracker {
    #[inline]
    pub(crate) fn needs_prune(&self, now_minute: i64) -> bool {
        let min_keep = now_minute.saturating_sub(MAX_CHURN_BUCKETS);
        self.buckets
            .first_key_value()
            .is_some_and(|(&m, _)| m < min_keep)
    }

    pub(crate) fn prune(&mut self, now_minute: i64, registry: &mut SchemaRegistry) {
        let min_keep = now_minute.saturating_sub(MAX_CHURN_BUCKETS);
        let mut dropped_any = false;
        while let Some((&m, _)) = self.buckets.first_key_value() {
            if m < min_keep {
                if let Some((_, bucket)) = self.buckets.pop_first() {
                    for sb in bucket.by_scope.values() {
                        sb.by_label.for_each(|lid, _| registry.dec_churn_ref(lid));
                        for (_, mb) in &sb.named_metrics {
                            mb.label_values
                                .for_each(|lid, _| registry.dec_churn_ref(lid));
                        }
                    }
                    dropped_any = true;
                }
            } else {
                break;
            }
        }
        self.label_overflow_minute.retain(|_, &mut m| m >= min_keep);
        if dropped_any {
            self.prune_epoch = self.prune_epoch.wrapping_add(1);
            registry.recycle_zero_ref(64);
        }
    }

    #[inline]
    fn record_preparsed(
        &mut self,
        registry: &mut SchemaRegistry,
        minute: i64,
        scope: ScopeId,
        metric: &str,
        label_pairs: &[(u32, u64)],
        label_overflowed: bool,
    ) {
        if label_overflowed {
            let entry = self.label_overflow_minute.entry(scope).or_insert(minute);
            if minute > *entry {
                *entry = minute;
            }
        }
        let bucket = self.buckets.entry(minute).or_default();
        let scope_bucket = bucket.by_scope.entry(scope).or_default();

        Self::record_into_scope_bucket(scope_bucket, registry, metric, label_pairs, 0, 0);
    }

    #[inline]
    fn record_into_scope_bucket(
        scope_bucket: &mut ScopeChurnBucket,
        registry: &mut SchemaRegistry,
        metric: &str,
        label_pairs: &[(u32, u64)],
        metric_skip_mask: u64,
        by_label_skip_mask: u64,
    ) -> Option<usize> {
        scope_bucket.new_series += 1;

        // Zero-allocation metric lookup on hit via `Borrow<str>`, returning direct Vec index.
        let bucket_idx = if let Some(&idx) = scope_bucket.named_metric_index.get(metric) {
            let metric_entry = &mut scope_bucket.named_metrics[idx].1;
            metric_entry.new_series += 1;
            for (hint, &(lid, vhash)) in label_pairs.iter().enumerate() {
                if hint < 64 && (metric_skip_mask & (1u64 << hint)) != 0 {
                    continue;
                }
                if let Some(sketch) = metric_entry.label_values.get_mut_hint(lid, hint) {
                    sketch.insert_hash(vhash);
                } else {
                    let mut sketch = ValueSketch::default();
                    sketch.insert_hash(vhash);
                    metric_entry.label_values.insert(lid, sketch);
                    registry.inc_churn_ref(lid);
                }
            }
            Some(idx)
        } else if scope_bucket.named_metrics.len() < MAX_CHURN_METRICS_PER_SCOPE_BUCKET {
            let mut metric_entry = MetricChurnBucket {
                new_series: 1,
                label_values: LabelIdMap::with_capacity(label_pairs.len()),
            };
            for (hint, &(lid, vhash)) in label_pairs.iter().enumerate() {
                if let Some(sketch) = metric_entry.label_values.get_mut_hint(lid, hint) {
                    sketch.insert_hash(vhash);
                } else {
                    let mut sketch = ValueSketch::default();
                    sketch.insert_hash(vhash);
                    metric_entry.label_values.insert(lid, sketch);
                    registry.inc_churn_ref(lid);
                }
            }
            let idx = scope_bucket.named_metrics.len();
            let boxed: Box<str> = metric.into();
            scope_bucket.named_metric_index.insert(boxed.clone(), idx);
            scope_bucket.named_metrics.push((boxed, metric_entry));
            Some(idx)
        } else {
            scope_bucket.overflow_new_series += 1;
            let ovf = scope_bucket
                .overflow_metric
                .get_or_insert_with(MetricChurnBucket::default);
            ovf.new_series += 1;
            None
        };

        for (hint, &(lid, vhash)) in label_pairs.iter().enumerate() {
            if let Some(lbl) = scope_bucket.by_label.get_mut_hint(lid, hint) {
                lbl.new_series += 1;
                if !(hint < 64 && (by_label_skip_mask & (1u64 << hint)) != 0) {
                    lbl.values.insert_hash(vhash);
                }
            } else {
                let mut lbl = LabelChurnBucket {
                    new_series: 1,
                    values: ValueSketch::default(),
                };
                lbl.values.insert_hash(vhash);
                scope_bucket.by_label.insert(lid, lbl);
                registry.inc_churn_ref(lid);
            }
        }
        bucket_idx
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn record_new_series_packed(
        &mut self,
        registry: &mut SchemaRegistry,
        wall_ms: i64,
        scope: ScopeId,
        packed: &[u8],
    ) {
        let minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        self.prune(minute, registry);
        let mut metric = UNKNOWN_METRIC;
        let mut label_pairs: LabelScratch<(u32, u64)> = LabelScratch::new((0, 0));
        let mut label_overflowed = false;
        for (name, value) in PackedLabelsIter::new(packed) {
            if name == "__name__" {
                metric = value;
            } else if let Some(lid) = registry.intern_label_name_for_scope(scope, name) {
                if !label_pairs.push((lid, deterministic_hash64(value.as_bytes()))) {
                    label_overflowed = true;
                    break;
                }
            } else {
                label_overflowed = true;
            }
        }
        self.record_preparsed(
            registry,
            minute,
            scope,
            metric,
            label_pairs.as_slice(),
            label_overflowed,
        );
    }

    pub(crate) fn approx_bytes(&self) -> usize {
        let mut total = 0usize;
        for bucket in self.buckets.values() {
            for sb in bucket.by_scope.values() {
                total += sb.named_metrics.capacity()
                    * std::mem::size_of::<(Box<str>, MetricChurnBucket)>()
                    + sb.named_metric_index.allocation_size()
                    + sb.by_label.allocation_size();
                for (name, mb) in &sb.named_metrics {
                    total += name.len();
                    total += mb.label_values.allocation_size();
                    mb.label_values.for_each(|_, sk| total += sk.approx_bytes());
                }
                sb.by_label
                    .for_each(|_, lb| total += lb.values.approx_bytes());
            }
        }
        total
    }

    /// O(metrics * labels) fast-path extractor for scopes with empty local baseline.
    /// Returns `Some(entries)` ONLY when `churn.buckets` over `s_min..=t_min` has zero metric
    /// overflow, zero label intern overflow, and exact series-count equality with `expected_created`.
    pub(crate) fn try_extract_compact_initial_metrics(
        &self,
        registry: &SchemaRegistry,
        scope: ScopeId,
        s_min: i64,
        t_min: i64,
        expected_created: u64,
    ) -> Option<Vec<CompactMetricAttributionEntry>> {
        if expected_created == 0 {
            return Some(Vec::new());
        }
        if self
            .label_overflow_minute
            .get(&scope)
            .is_some_and(|&m| m >= s_min)
        {
            return None;
        }
        let mut total_new = 0u64;
        let mut merged: BTreeMap<String, (u64, BTreeMap<String, ValueSketch>)> = BTreeMap::new();
        for (_, bucket) in self.buckets.range(s_min..=t_min) {
            let Some(sb) = bucket.by_scope.get(&scope) else {
                continue;
            };
            if sb.overflow_new_series > 0 || sb.overflow_metric.is_some() {
                return None;
            }
            total_new = total_new.saturating_add(sb.new_series);
            for (mname, mb) in &sb.named_metrics {
                if mb.new_series == 0 {
                    continue;
                }
                let (cnt, lmap) = merged
                    .entry(mname.to_string())
                    .or_insert_with(|| (0, BTreeMap::new()));
                *cnt = cnt.saturating_add(mb.new_series);
                mb.label_values
                    .try_for_each(|lid, sk| {
                        let lname = registry.label_name(lid).ok_or(())?;
                        lmap.entry(lname.to_owned()).or_default().merge(sk);
                        Ok::<(), ()>(())
                    })
                    .ok()?;
            }
        }
        if total_new != expected_created {
            return None;
        }
        let out = merged
            .into_iter()
            .map(|(metric, (created_series_count, lmap))| {
                let labels = lmap
                    .into_iter()
                    .map(|(label, sk)| CompactLabelSummary {
                        label,
                        created_values: Some(CompactValueSketch::from(&sk)),
                        ..CompactLabelSummary::default()
                    })
                    .collect();
                CompactMetricAttributionEntry {
                    scope_id: scope.0,
                    metric,
                    baseline_series_count: 0,
                    created_series_count,
                    labels,
                    local_combo_counts: Vec::new(),
                }
            })
            .collect();
        Some(out)
    }
}

/// Dual-layer 64 KiB paged memory budget enforcing both node-wide (`min(256 MiB, M/16)`)
/// and per-product (`min(96 MiB, node/2)`) ceilings across B1 minute bitmaps and caches.
#[derive(Clone, Debug)]
pub(crate) struct GovernancePageBudget {
    node_limit_pages: usize,
    product_limit_pages: usize,
    reserved_pages_total: usize,
    peak_pages_total: usize,
    reserved_pages_by_scope: FastHashMap<ScopeId, usize>,
    /// Latest minute bucket where a scope failed to reserve a budget page.
    /// Any query window overlapping `<= overflow_minute` marks that scope incomplete.
    overflow_minute_by_scope: FastHashMap<ScopeId, i64>,
    overflow_events: u64,
}

impl Default for GovernancePageBudget {
    fn default() -> Self {
        Self::new(DEFAULT_PROCESS_MEMORY_TARGET_BYTES)
    }
}

impl GovernancePageBudget {
    pub(crate) fn new(process_memory_target_bytes: usize) -> Self {
        let node_bytes = MAX_NODE_GOVERNANCE_BUDGET_BYTES
            .min(process_memory_target_bytes / 16)
            .max(GOVERNANCE_PAGE_BYTES * 2);
        let product_bytes = MAX_PRODUCT_GOVERNANCE_BUDGET_BYTES
            .min(node_bytes / 2)
            .max(GOVERNANCE_PAGE_BYTES);
        Self::with_limits(
            node_bytes / GOVERNANCE_PAGE_BYTES,
            product_bytes / GOVERNANCE_PAGE_BYTES,
        )
    }

    pub(crate) fn with_limits(node_limit_pages: usize, product_limit_pages: usize) -> Self {
        let node_pages = node_limit_pages.max(1);
        let product_pages = product_limit_pages.clamp(1, node_pages);
        Self {
            node_limit_pages: node_pages,
            product_limit_pages: product_pages,
            reserved_pages_total: 0,
            peak_pages_total: 0,
            reserved_pages_by_scope: FastHashMap::new(),
            overflow_minute_by_scope: FastHashMap::new(),
            overflow_events: 0,
        }
    }

    pub(crate) fn try_reserve(&mut self, scope: ScopeId, pages: usize) -> bool {
        if pages == 0 {
            return true;
        }
        let scope_used = self
            .reserved_pages_by_scope
            .get(&scope)
            .copied()
            .unwrap_or(0);
        if scope_used.saturating_add(pages) > self.product_limit_pages {
            return false;
        }
        if self.reserved_pages_total.saturating_add(pages) > self.node_limit_pages {
            return false;
        }
        self.reserved_pages_total += pages;
        if self.reserved_pages_total > self.peak_pages_total {
            self.peak_pages_total = self.reserved_pages_total;
        }
        *self.reserved_pages_by_scope.entry(scope).or_default() = scope_used + pages;
        true
    }

    pub(crate) fn release(&mut self, scope: ScopeId, pages: usize) {
        if pages == 0 {
            return;
        }
        self.reserved_pages_total = self.reserved_pages_total.saturating_sub(pages);
        if let hashbrown::hash_map::Entry::Occupied(mut e) =
            self.reserved_pages_by_scope.entry(scope)
        {
            let next = e.get().saturating_sub(pages);
            if next == 0 {
                e.remove();
            } else {
                *e.get_mut() = next;
            }
        }
    }

    pub(crate) fn record_overflow(&mut self, scope: ScopeId, minute: i64) {
        self.overflow_events = self.overflow_events.saturating_add(1);
        let entry = self.overflow_minute_by_scope.entry(scope).or_insert(minute);
        if minute > *entry {
            *entry = minute;
        }
    }

    pub(crate) fn has_overflow_in_window(&self, scope: ScopeId, min_minute: i64) -> bool {
        self.overflow_minute_by_scope
            .get(&scope)
            .is_some_and(|&m| m >= min_minute)
    }

    pub(crate) fn prune_overflows(&mut self, min_keep_minute: i64) {
        self.overflow_minute_by_scope
            .retain(|_, &mut m| m >= min_keep_minute);
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn reserved_bytes(&self) -> usize {
        self.reserved_pages_total * GOVERNANCE_PAGE_BYTES
    }

    #[allow(dead_code)]
    #[inline]
    pub(crate) fn peak_bytes(&self) -> usize {
        self.peak_pages_total * GOVERNANCE_PAGE_BYTES
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn overflow_events(&self) -> u64 {
        self.overflow_events
    }
}

/// 24-byte 64-ID block record for minute-level XOR membership delta and fresh-created OR bitmap.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct MinuteBlockEntry {
    pub block: u64,
    /// XOR net membership flip in this minute:
    /// - `Update::Added` flips bit in `cur_bucket = wall_ms.div_euclid(60_000)`;
    /// - Expiration flips bit in `expire_bucket = (deadline - 1).div_euclid(60_000)`.
    pub delta: u64,
    /// OR bitmap of fresh newly created IDs settled in this minute.
    pub created: u64,
}

const _: () = assert!(size_of::<MinuteBlockEntry>() == 24);

#[derive(Default)]
struct MinuteScopeBlocks {
    blocks: FastHashMap<u64, MinuteBlockEntry>,
    charged_pages: usize,
}

impl MinuteScopeBlocks {
    #[inline]
    fn required_pages(&self) -> usize {
        if self.blocks.is_empty() {
            return 0;
        }
        // Amortize 48 B per block entry (24 B struct + hash metadata/load factor).
        let bytes = self.blocks.len().saturating_mul(48);
        bytes.div_ceil(GOVERNANCE_PAGE_BYTES)
    }
}

/// Per-minute `(entered ^ left)` and `created` 64-ID block bitmaps bounded by `GovernancePageBudget`.
#[derive(Default)]
pub(crate) struct MinuteDeltaLog {
    buckets: BTreeMap<i64, FastHashMap<(TabletId, ScopeId), MinuteScopeBlocks>>,
    pub budget: GovernancePageBudget,
}

impl MinuteDeltaLog {
    pub(crate) fn with_budget(budget: GovernancePageBudget) -> Self {
        Self {
            buckets: BTreeMap::new(),
            budget,
        }
    }

    pub(crate) fn prune(&mut self, now_minute: i64) {
        let min_keep = now_minute.saturating_sub(MAX_CHURN_BUCKETS);
        while let Some((&m, _)) = self.buckets.first_key_value() {
            if m < min_keep {
                if let Some((_, map)) = self.buckets.pop_first() {
                    for ((_, scope), blk) in map {
                        self.budget.release(scope, blk.charged_pages);
                    }
                }
            } else {
                break;
            }
        }
        self.budget.prune_overflows(min_keep);
    }

    pub(crate) fn forget_tablet(&mut self, tablet: TabletId) {
        let mut empty_minutes = Vec::new();
        for (&minute, map) in &mut self.buckets {
            let mut to_remove = Vec::new();
            for (&(tid, scope), blk) in map.iter() {
                if tid == tablet {
                    to_remove.push((tid, scope, blk.charged_pages));
                }
            }
            for (tid, scope, pages) in to_remove {
                map.remove(&(tid, scope));
                self.budget.release(scope, pages);
            }
            if map.is_empty() {
                empty_minutes.push(minute);
            }
        }
        for m in empty_minutes {
            self.buckets.remove(&m);
        }
    }

    fn update_block(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
        minute: i64,
        block: u64,
        delta_xor: u64,
        created_or: u64,
    ) {
        if delta_xor == 0 && created_or == 0 {
            return;
        }
        let scope_blocks = self
            .buckets
            .entry(minute)
            .or_default()
            .entry((tablet, scope))
            .or_default();

        if let Some(existing) = scope_blocks.blocks.get_mut(&block) {
            existing.delta ^= delta_xor;
            existing.created |= created_or;
            if existing.delta == 0 && existing.created == 0 {
                scope_blocks.blocks.remove(&block);
                let needed = scope_blocks.required_pages();
                if needed < scope_blocks.charged_pages {
                    let freed = scope_blocks.charged_pages - needed;
                    scope_blocks.charged_pages = needed;
                    self.budget.release(scope, freed);
                }
            }
            return;
        }

        // Precheck page budget before inserting a new 64-ID block entry.
        let next_bytes = (scope_blocks.blocks.len().saturating_add(1)).saturating_mul(48);
        let needed_pages = next_bytes.div_ceil(GOVERNANCE_PAGE_BYTES);
        if needed_pages > scope_blocks.charged_pages {
            let extra = needed_pages - scope_blocks.charged_pages;
            if !self.budget.try_reserve(scope, extra) {
                self.budget.record_overflow(scope, minute);
                return;
            }
            scope_blocks.charged_pages = needed_pages;
        }
        scope_blocks.blocks.insert(
            block,
            MinuteBlockEntry {
                block,
                delta: delta_xor,
                created: created_or,
            },
        );
    }

    #[inline]
    pub(crate) fn record_delta(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
        minute: i64,
        block: u64,
        mask: u64,
    ) {
        self.update_block(tablet, scope, minute, block, mask, 0);
    }

    #[inline]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn record_created(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
        minute: i64,
        block: u64,
        mask: u64,
    ) {
        self.update_block(tablet, scope, minute, block, 0, mask);
    }

    #[inline]
    pub(crate) fn record_block_masks(
        &mut self,
        tablet: TabletId,
        scope: ScopeId,
        minute: i64,
        block: u64,
        delta_xor: u64,
        created_or: u64,
    ) {
        self.update_block(tablet, scope, minute, block, delta_xor, created_or);
    }

    /// Reconstructs exact active-at-`S` baseline IDs and `[S, T)` created IDs by starting from
    /// the current active bitsets (at `now_min`), XORing `delta` across `s_min..=now_min` so
    /// post-cut future mutations never leak into `Baseline(S)`, and ORing `created` strictly
    /// across `s_min..=t_min`.
    pub(crate) fn reconstruct_window(
        &self,
        current_active: &BTreeMap<(TabletId, ScopeId, u64), u64>,
        s_min: i64,
        t_min: i64,
        now_min: i64,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> WindowIdentitySets {
        let allowed = |s: ScopeId| scope_filter.is_none_or(|f| f.contains(&s));
        let mut baseline_masks: BTreeMap<(TabletId, ScopeId, u64), u64> = BTreeMap::new();
        let mut created_masks: BTreeMap<(TabletId, ScopeId, u64), u64> = BTreeMap::new();
        let mut scopes_seen: BTreeSet<ScopeId> = BTreeSet::new();

        for (&(tid, scope, block), &mask) in current_active {
            if mask != 0 && allowed(scope) {
                baseline_masks.insert((tid, scope, block), mask);
                scopes_seen.insert(scope);
            }
        }

        let delta_end = t_min.max(now_min);
        if s_min <= delta_end {
            for (&minute, map) in self.buckets.range(s_min..=delta_end) {
                for (&(tid, scope), sb) in map {
                    if !allowed(scope) {
                        continue;
                    }
                    scopes_seen.insert(scope);
                    for entry in sb.blocks.values() {
                        if entry.delta != 0 {
                            let m = baseline_masks.entry((tid, scope, entry.block)).or_default();
                            *m ^= entry.delta;
                        }
                        if minute <= t_min && entry.created != 0 {
                            let c = created_masks.entry((tid, scope, entry.block)).or_default();
                            *c |= entry.created;
                        }
                    }
                }
            }
        }

        let mut baseline_ids: BTreeMap<(TabletId, ScopeId), Vec<SeriesId>> = BTreeMap::new();
        for ((tid, scope, block), mut mask) in baseline_masks {
            if mask == 0 {
                continue;
            }
            let out = baseline_ids.entry((tid, scope)).or_default();
            while mask != 0 {
                let tz = mask.trailing_zeros();
                mask &= !(1u64 << tz);
                out.push(SeriesId((block << 6) | u64::from(tz)));
            }
        }

        let mut created_ids: BTreeMap<(TabletId, ScopeId), Vec<SeriesId>> = BTreeMap::new();
        for ((tid, scope, block), mut mask) in created_masks {
            if mask == 0 {
                continue;
            }
            let out = created_ids.entry((tid, scope)).or_default();
            while mask != 0 {
                let tz = mask.trailing_zeros();
                mask &= !(1u64 << tz);
                out.push(SeriesId((block << 6) | u64::from(tz)));
            }
        }

        let budget_incomplete_scopes: BTreeSet<ScopeId> = scopes_seen
            .into_iter()
            .filter(|&scope| self.budget.has_overflow_in_window(scope, s_min))
            .collect();

        WindowIdentitySets {
            baseline_ids,
            created_ids,
            budget_incomplete_scopes,
        }
    }

    /// Reconstructs compact block-level bitmasks for ONE scope without expanding `Vec<SeriesId>`.
    pub(crate) fn reconstruct_scope_blocks(
        &self,
        current_active: &BTreeMap<(TabletId, u64), u64>,
        scope: ScopeId,
        s_min: i64,
        t_min: i64,
        now_min: i64,
    ) -> ScopeWindowBlocks {
        let mut baseline_blocks: BTreeMap<(TabletId, u64), u64> = BTreeMap::new();
        let mut created_blocks: BTreeMap<(TabletId, u64), u64> = BTreeMap::new();

        for (&(tid, block), &mask) in current_active {
            if mask != 0 {
                baseline_blocks.insert((tid, block), mask);
            }
        }

        let delta_end = t_min.max(now_min);
        if s_min <= delta_end {
            for (&minute, map) in self.buckets.range(s_min..=delta_end) {
                for (&(tid, sc), sb) in map {
                    if sc != scope {
                        continue;
                    }
                    for entry in sb.blocks.values() {
                        if entry.delta != 0 {
                            let m = baseline_blocks.entry((tid, entry.block)).or_default();
                            *m ^= entry.delta;
                        }
                        if minute <= t_min && entry.created != 0 {
                            let c = created_blocks.entry((tid, entry.block)).or_default();
                            *c |= entry.created;
                        }
                    }
                }
            }
        }

        baseline_blocks.retain(|_, mask| *mask != 0);
        created_blocks.retain(|_, mask| *mask != 0);
        let budget_incomplete = self.budget.has_overflow_in_window(scope, s_min);

        ScopeWindowBlocks {
            baseline_blocks,
            created_blocks,
            budget_incomplete,
        }
    }
}

impl MinuteDeltaLog {
    /// Reconstructs compact block-level bitmasks for all matching scopes without expanding
    /// `Vec<SeriesId>` (O(blocks) memory and lock time).
    pub(crate) fn reconstruct_window_blocks(
        &self,
        current_active: &BTreeMap<(TabletId, ScopeId, u64), u64>,
        s_min: i64,
        t_min: i64,
        now_min: i64,
        scope_filter: Option<&BTreeSet<ScopeId>>,
    ) -> BTreeMap<ScopeId, ScopeWindowBlocks> {
        let allowed = |s: ScopeId| scope_filter.is_none_or(|f| f.contains(&s));
        let mut out: BTreeMap<ScopeId, ScopeWindowBlocks> = BTreeMap::new();

        for (&(tid, scope, block), &mask) in current_active {
            if mask != 0 && allowed(scope) {
                out.entry(scope)
                    .or_default()
                    .baseline_blocks
                    .insert((tid, block), mask);
            }
        }

        let delta_end = t_min.max(now_min);
        if s_min <= delta_end {
            for (&minute, map) in self.buckets.range(s_min..=delta_end) {
                for (&(tid, scope), sb) in map {
                    if !allowed(scope) {
                        continue;
                    }
                    let entry_blocks = out.entry(scope).or_default();
                    for entry in sb.blocks.values() {
                        if entry.delta != 0 {
                            let m = entry_blocks
                                .baseline_blocks
                                .entry((tid, entry.block))
                                .or_default();
                            *m ^= entry.delta;
                        }
                        if minute <= t_min && entry.created != 0 {
                            let c = entry_blocks
                                .created_blocks
                                .entry((tid, entry.block))
                                .or_default();
                            *c |= entry.created;
                        }
                    }
                }
            }
        }

        out.retain(|&scope, blocks| {
            blocks.baseline_blocks.retain(|_, mask| *mask != 0);
            blocks.created_blocks.retain(|_, mask| *mask != 0);
            blocks.budget_incomplete = self.budget.has_overflow_in_window(scope, s_min);
            !blocks.baseline_blocks.is_empty()
                || !blocks.created_blocks.is_empty()
                || blocks.budget_incomplete
        });
        out
    }
}

/// Compact block-level bitmask snapshot for one scope over `[S, T)` — O(blocks), zero `Vec<SeriesId>`.
#[derive(Clone, Debug, Default)]
pub(crate) struct ScopeWindowBlocks {
    pub baseline_blocks: BTreeMap<(TabletId, u64), u64>,
    pub created_blocks: BTreeMap<(TabletId, u64), u64>,
    pub budget_incomplete: bool,
}

impl ScopeWindowBlocks {
    pub(crate) fn referenced_tablets(&self) -> BTreeSet<TabletId> {
        let mut out = BTreeSet::new();
        for &(tid, _) in self.baseline_blocks.keys() {
            out.insert(tid);
        }
        for &(tid, _) in self.created_blocks.keys() {
            out.insert(tid);
        }
        out
    }

    pub(crate) fn created_count(&self) -> u64 {
        self.created_blocks
            .values()
            .map(|&mask| u64::from(mask.count_ones()))
            .sum()
    }

    pub(crate) fn approx_bytes(&self) -> usize {
        (self.baseline_blocks.len() + self.created_blocks.len()).saturating_mul(48)
    }
}

/// Reconstructed exact baseline-at-`S` and created-in-`[S, T)` identity sets for a storage node.
#[derive(Clone, Debug, Default)]
pub(crate) struct WindowIdentitySets {
    pub baseline_ids: BTreeMap<(TabletId, ScopeId), Vec<SeriesId>>,
    pub created_ids: BTreeMap<(TabletId, ScopeId), Vec<SeriesId>>,
    pub budget_incomplete_scopes: BTreeSet<ScopeId>,
}

/// Exact canonical label tuple decoded for one newly created series (used in B1 per-series attribution).
/// Transmitted ONLY between authorized internal peers, NEVER exposed in HTTP responses or logs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SeriesLabelTuple {
    pub scope_id: u32,
    pub metric: String,
    /// Sorted `(label_name, exact_canonical_value_bytes)` pairs (excluding `__name__`).
    pub labels: Vec<(String, Vec<u8>)>,
}

impl SeriesLabelTuple {
    #[allow(dead_code)]
    pub(crate) fn from_packed(scope_id: u32, packed: &[u8]) -> Self {
        let mut metric = UNKNOWN_METRIC.to_owned();
        let mut labels = Vec::new();
        for (k, v) in PackedLabelsIter::new(packed) {
            if k == "__name__" {
                metric = v.to_owned();
            } else {
                labels.push((k.to_owned(), v.as_bytes().to_vec()));
            }
        }
        labels.sort_by(|a, b| a.0.cmp(&b.0));
        Self {
            scope_id,
            metric,
            labels,
        }
    }

    pub(crate) fn from_directory(
        scope_id: u32,
        dir: &ReplicaSeriesDirectory,
        series_id: SeriesId,
    ) -> Option<Self> {
        let mut metric: Option<String> = None;
        let mut labels = Vec::new();
        let found = dir.visit_labels(series_id, |k, v| {
            if k == "__name__" {
                metric = Some(v.to_owned());
            } else {
                labels.push((k.to_owned(), v.as_bytes().to_vec()));
            }
            true
        });
        if !found {
            return None;
        }
        labels.sort_by(|a, b| a.0.cmp(&b.0));
        Some(Self {
            scope_id,
            metric: metric.unwrap_or_else(|| UNKNOWN_METRIC.to_owned()),
            labels,
        })
    }
}

/// Exact per-label baseline value set for a single `(scope_id, metric)` across all primaries.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BaselineLabelValues {
    /// Count of baseline-active series carrying this label (comparing against
    /// `MetricBaselineSummary::baseline_series_count` detects label deletion / `ABSENT`).
    pub series_with_label: u64,
    /// Exact canonical byte values observed in the baseline (immune to 64-bit hash collisions).
    pub values: BTreeSet<Vec<u8>>,
}

/// Mergeable per-`(scope_id, metric)` baseline dictionary across all primary shards.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MetricBaselineSummary {
    pub baseline_series_count: u64,
    pub label_values: BTreeMap<String, BaselineLabelValues>,
}

impl MetricBaselineSummary {
    pub(crate) fn add_series_labels(&mut self, labels: &[(String, Vec<u8>)]) {
        self.baseline_series_count = self.baseline_series_count.saturating_add(1);
        for (lname, val) in labels {
            let entry = self.label_values.entry(lname.clone()).or_default();
            entry.series_with_label = entry.series_with_label.saturating_add(1);
            entry.values.insert(val.clone());
        }
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        self.baseline_series_count = self
            .baseline_series_count
            .saturating_add(other.baseline_series_count);
        for (lname, other_vals) in &other.label_values {
            let entry = self.label_values.entry(lname.clone()).or_default();
            entry.series_with_label = entry
                .series_with_label
                .saturating_add(other_vals.series_with_label);
            for v in &other_vals.values {
                entry.values.insert(v.clone());
            }
        }
    }
}

/// Classification of the baseline used for per-series churn attribution (REPORT.md §2.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BaselineKind {
    /// Verified non-empty baseline at `S` across all primaries.
    Established,
    /// Verified continuous history with 0 active series at `S` (brand-new product/metric).
    Initial,
    /// Missing history (restart/handoff/page-budget overflow/missing peer): NO D-1 fallback.
    #[default]
    Incomplete,
}

/// Exact per-`(scope_id, metric)` attribution result satisfying conservation:
/// `attributed_churn + recombination + initial_new + incomplete == total_new`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExactMetricAttribution {
    pub baseline_kind: BaselineKind,
    pub total_new: u64,
    pub attributed_churn: u64,
    pub recombination: u64,
    pub initial_new: u64,
    pub incomplete: u64,
    pub by_label_churn: BTreeMap<String, u64>,
    pub initial_distribution: BTreeMap<String, u64>,
    pub co_change_series_by_label: BTreeMap<String, u64>,
    pub distinct_new_values_by_label: BTreeMap<String, u64>,
    pub new_series_with_label: BTreeMap<String, u64>,
}

/// Exact cluster-wide per-`(scope_id, metric)` attribution map produced from cross-primary union.
#[derive(Clone, Debug, Default)]
pub(crate) struct ExactClusterAttribution {
    pub metrics: BTreeMap<(u32, String), ExactMetricAttribution>,
}

/// Exact per-series attribution engine (REPORT.md §2.1):
/// - Never uses `D - 1` weighting.
/// - Compares exact canonical value bytes against cross-primary unioned baseline `B`.
/// - Distinguishes `Established`, `Initial`, `recombination`, and `Incomplete`.
/// - Detects label deletion (`ABSENT`) strictly separately from explicit empty value `""`.
pub(crate) fn attribute_metric_exact(
    baseline: Option<&MetricBaselineSummary>,
    baseline_complete: bool,
    new_series: &[SeriesLabelTuple],
) -> ExactMetricAttribution {
    let mut out = ExactMetricAttribution {
        total_new: new_series.len() as u64,
        ..ExactMetricAttribution::default()
    };
    for series in new_series {
        for (lname, _) in &series.labels {
            *out.new_series_with_label.entry(lname.clone()).or_default() += 1;
        }
    }
    if new_series.is_empty() {
        out.baseline_kind = if !baseline_complete {
            BaselineKind::Incomplete
        } else if baseline.is_some_and(|b| b.baseline_series_count > 0) {
            BaselineKind::Established
        } else {
            BaselineKind::Initial
        };
        return out;
    }

    if !baseline_complete {
        out.baseline_kind = BaselineKind::Incomplete;
        out.incomplete = out.total_new;
        return out;
    }

    let Some(base) = baseline.filter(|b| b.baseline_series_count > 0) else {
        // Known-empty baseline (brand-new product/metric): equal split among multi-value labels only.
        out.baseline_kind = BaselineKind::Initial;
        out.initial_new = out.total_new;
        let mut distinct_vals: BTreeMap<String, BTreeSet<Vec<u8>>> = BTreeMap::new();
        for series in new_series {
            for (lname, val) in &series.labels {
                distinct_vals
                    .entry(lname.clone())
                    .or_default()
                    .insert(val.clone());
            }
        }
        let mut multi_labels: Vec<(String, u64)> = Vec::new();
        for (lname, vals) in distinct_vals {
            let cnt = vals.len() as u64;
            out.distinct_new_values_by_label.insert(lname.clone(), cnt);
            if cnt > 1 {
                multi_labels.push((lname, 1));
            }
        }
        if !multi_labels.is_empty() {
            for (lname, share) in distribute_proportional(out.total_new, &multi_labels) {
                if share > 0 {
                    out.initial_distribution.insert(lname, share);
                }
            }
        }
        return out;
    };

    out.baseline_kind = BaselineKind::Established;
    // Labels present on 100% of baseline series: omitting such a label introduces a brand-new `ABSENT` state.
    let required_labels: Vec<&str> = base
        .label_values
        .iter()
        .filter(|(_, lv)| lv.series_with_label == base.baseline_series_count)
        .map(|(k, _)| k.as_str())
        .collect();

    let mut combo_counts: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut new_vals_per_label: BTreeMap<String, BTreeSet<Vec<u8>>> = BTreeMap::new();
    let mut absent_changed_labels: BTreeSet<String> = BTreeSet::new();

    for series in new_series {
        let mut changing: Vec<String> = Vec::new();
        for (lname, val) in &series.labels {
            let in_baseline = base
                .label_values
                .get(lname)
                .is_some_and(|lv| lv.values.contains(val));
            if !in_baseline {
                changing.push(lname.clone());
                new_vals_per_label
                    .entry(lname.clone())
                    .or_default()
                    .insert(val.clone());
            }
        }
        for &req_lbl in &required_labels {
            let present = series
                .labels
                .binary_search_by(|(k, _)| k.as_str().cmp(req_lbl))
                .is_ok();
            if !present {
                changing.push(req_lbl.to_owned());
                absent_changed_labels.insert(req_lbl.to_owned());
            }
        }
        changing.sort_unstable();
        changing.dedup();
        if changing.is_empty() {
            out.recombination += 1;
        } else {
            if changing.len() >= 2 {
                for l in &changing {
                    *out.co_change_series_by_label.entry(l.clone()).or_default() += 1;
                }
            }
            *combo_counts.entry(changing).or_default() += 1;
        }
    }

    for (combo, count) in combo_counts {
        let weights: Vec<(String, u64)> = combo.into_iter().map(|l| (l, 1)).collect();
        for (lname, votes) in distribute_proportional(count, &weights) {
            if votes > 0 {
                *out.by_label_churn.entry(lname).or_default() += votes;
                out.attributed_churn += votes;
            }
        }
    }
    for (lname, vals) in new_vals_per_label {
        let extra_absent = u64::from(absent_changed_labels.contains(&lname));
        out.distinct_new_values_by_label
            .insert(lname, vals.len() as u64 + extra_absent);
    }
    for lname in absent_changed_labels {
        out.distinct_new_values_by_label.entry(lname).or_insert(1);
    }
    debug_assert_eq!(out.attributed_churn + out.recombination, out.total_new);
    out
}

const HOT_METRIC_CACHE_SLOTS: usize = 64;

struct HotLabelSlot {
    name: Box<[u8]>,
    val: Box<[u8]>,
    lid: u32,
    vhash: u64,
}

struct HotMetricSlot {
    scope: ScopeId,
    metric_bytes: Box<[u8]>,
    metric_str: Box<str>,
    schema_id: u32,
    minute: i64,
    seen_static_mask: u64,
    bucket_idx: usize,
}

/// Persistent zero-stack-memset hot-path cache on `GovernanceState` for `settle_with_labels`.
/// Eliminates repeated label-name lookups, static-value FNV-1a hashing, schema sorting, and
/// per-series static `ValueSketch`/`by_label` loops across sub-batches and interleaved metrics.
#[derive(Default)]
pub(crate) struct GovernanceHotCache {
    registry_epoch: u64,
    prune_epoch: u64,
    label_slots: Vec<HotLabelSlot>,
    sorted_lids: Vec<u32>,
    by_label_scope: ScopeId,
    by_label_minute: i64,
    by_label_static_mask: u64,
    metrics: Vec<HotMetricSlot>,
    // Reusable scratch buffers (zero per-series stack memset & zero heap alloc after warmup).
    scratch_changed: Vec<(usize, u32, u64)>,
    scratch_pairs: Vec<(u32, u64)>,
    scratch_ids: Vec<u32>,
}

impl GovernanceHotCache {
    #[inline]
    fn sync_epochs(&mut self, reg_epoch: u64, prune_epoch: u64) {
        if self.registry_epoch != reg_epoch || self.prune_epoch != prune_epoch {
            self.registry_epoch = reg_epoch;
            self.prune_epoch = prune_epoch;
            self.label_slots.clear();
            self.sorted_lids.clear();
            self.by_label_static_mask = 0;
            self.metrics.clear();
        }
    }
}

pub(crate) struct GovernanceState {
    pub enabled: bool,
    pub registry: SchemaRegistry,
    pub churn: ChurnWindowTracker,
    pub minute_log: MinuteDeltaLog,
    pub quota_rejections: u64,
    hot_cache: GovernanceHotCache,
}

/// Default bounded workspace memory budget (8 MiB) for one off-lock local 429 exact attribution.
/// When a metric's working set exceeds this budget, the aggregator transparently switches to
/// bounded multi-pass cursor/semi-join replay — NEVER skipping or truncating by ID count.
pub(crate) const DEFAULT_429_WORKSPACE_BYTES: usize = 8 << 20;
const LOCAL_429_CACHE_MAX_ENTRIES: usize = 32;

/// Exact local-node 15-minute confirmed attribution for a single scope (used off-lock on HTTP 429).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LocalScope15mAttribution {
    /// Total confirmed new series in this scope on this node over `[S, T)`.
    pub confirmed_15m_total: u64,
    /// Confirmed 15m new-series counts per metric (from exact decoded tuples).
    pub metric_new_counts: BTreeMap<String, u64>,
    /// Exact per-label `(attributed_new_series, distinct_new_values)` from `attribute_metric_exact`.
    pub by_label: BTreeMap<String, (u64, u64)>,
    /// Recombination count (new combinations of existing baseline values) in `[S, T)`.
    pub recombination: u64,
    /// Explicit reason when exact attribution cannot be certified (never equal-split or fabricated).
    pub incomplete_reason: Option<&'static str>,
}

/// Versioned cache key isolating each scope's attribution version from unrelated products and
/// ensuring pure historical backfills, expirations, handoffs, and minute rollovers invalidate cleanly.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Local429CacheKey {
    pub scope: ScopeId,
    pub global_epoch: u64,
    pub scope_version: u64,
    pub minute: i64,
}

/// Compact fallback metric/churn counts captured under `cardinality` lock so off-lock 429
/// formatting never needs to re-acquire `cardinality.write()`.
#[derive(Clone, Debug, Default)]
pub(crate) struct Local429FallbackSummary {
    pub active_metrics: BTreeMap<String, u64>,
    pub fallback_15m_total: u64,
    pub fallback_15m_metrics: BTreeMap<String, u64>,
}

/// Lightweight O(blocks) capture taken inside `cardinality` lock for off-lock D3–D5 attribution.
#[derive(Clone, Debug)]
pub(crate) struct Local429Capture {
    pub cache_key: Local429CacheKey,
    pub blocks: ScopeWindowBlocks,
    pub tablet_generations: BTreeMap<TabletId, u64>,
    pub continuous_since_ms: i64,
    pub window_start_ms: i64,
    pub governance_enabled: bool,
}

/// Bounded per-scope cache of off-lock 429 exact attributions keyed by `Local429CacheKey`.
#[derive(Default)]
pub(crate) struct Local429AttrCache {
    entries: Vec<(Local429CacheKey, LocalScope15mAttribution)>,
}

impl Local429AttrCache {
    pub(crate) fn get(&self, key: Local429CacheKey) -> Option<LocalScope15mAttribution> {
        self.entries
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.clone())
    }

    pub(crate) fn insert(&mut self, key: Local429CacheKey, val: LocalScope15mAttribution) {
        if let Some((_, existing)) = self.entries.iter_mut().find(|(k, _)| *k == key) {
            *existing = val;
            return;
        }
        if self.entries.len() >= LOCAL_429_CACHE_MAX_ENTRIES {
            self.entries.remove(0);
        }
        self.entries.push((key, val));
    }
}

/// Iterates every set `(TabletId, SeriesId)` bit in sorted block order with O(1) memory.
fn iter_block_ids(
    blocks: &BTreeMap<(TabletId, u64), u64>,
) -> impl Iterator<Item = (TabletId, SeriesId)> + '_ {
    blocks.iter().flat_map(|(&(tid, blk), &initial_mask)| {
        let mut mask = initial_mask;
        std::iter::from_fn(move || {
            if mask == 0 {
                return None;
            }
            let tz = mask.trailing_zeros();
            mask &= !(1u64 << tz);
            Some((tid, SeriesId((blk << 6) | u64::from(tz))))
        })
    })
}

/// Returns `Ok(Some(metric))` if the series exists in `dirs`, or `Ok(None)` if directory/ID is missing.
fn series_metric_name(
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    tid: TabletId,
    sid: SeriesId,
) -> Option<String> {
    let dir = dirs.get(&tid)?;
    let mut metric: Option<String> = None;
    let found = dir.visit_labels(sid, |k, v| {
        if k == "__name__" {
            metric = Some(v.to_owned());
            return false;
        }
        true
    });
    if !found {
        return None;
    }
    Some(metric.unwrap_or_else(|| UNKNOWN_METRIC.to_owned()))
}

/// Visits labels of `(tid, sid)` into reusable `buf` if its `__name__` matches `target_metric`.
/// Returns `Some(true)` if matched, `Some(false)` if different metric, `None` if missing in dir.
fn read_series_if_metric(
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    tid: TabletId,
    sid: SeriesId,
    target_metric: &str,
    buf: &mut Vec<(String, Vec<u8>)>,
) -> Option<bool> {
    let dir = dirs.get(&tid)?;
    buf.clear();
    let mut metric_seen: Option<bool> = None;
    let found = dir.visit_labels(sid, |k, v| {
        if k == "__name__" {
            let matches = v == target_metric;
            metric_seen = Some(matches);
            return matches;
        }
        buf.push((k.to_owned(), v.as_bytes().to_vec()));
        true
    });
    if !found {
        return None;
    }
    let matches = metric_seen.unwrap_or_else(|| target_metric == UNKNOWN_METRIC);
    if !matches {
        buf.clear();
        return Some(false);
    }
    buf.sort_by(|a, b| a.0.cmp(&b.0));
    Some(true)
}

/// Exact cursor-based bounded distinct-value counter for one `(metric, label)` over `blocks`.
/// Keeps only the smallest `K >= 1` distinct values strictly greater than `cursor` that fit inside
/// `workspace_budget_bytes`, guaranteeing exact distinct count in bounded RAM regardless of N.
#[allow(clippy::too_many_arguments)]
fn count_distinct_values_bounded(
    blocks: &BTreeMap<(TabletId, u64), u64>,
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    target_metric: &str,
    target_label: &str,
    exclude_set: Option<&std::collections::HashSet<Vec<u8>>>,
    exclude_baseline_blocks: Option<&BTreeMap<(TabletId, u64), u64>>,
    workspace_budget_bytes: usize,
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<u64, String> {
    let budget = workspace_budget_bytes.max(128);
    let mut cursor: Option<Vec<u8>> = None;
    let mut total_distinct: u64 = 0;
    let mut row_buf: Vec<(String, Vec<u8>)> = Vec::new();
    let mut step = 0usize;

    loop {
        let mut window: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut window_bytes: usize = 0;

        for (tid, sid) in iter_block_ids(blocks) {
            if step & 0xff == 0 && should_abort() {
                return Err("peer RPC deadline exceeded".to_owned());
            }
            step += 1;
            if read_series_if_metric(dirs, tid, sid, target_metric, &mut row_buf) != Some(true) {
                continue;
            }
            for (k, v) in &row_buf {
                if k != target_label {
                    continue;
                }
                if cursor
                    .as_ref()
                    .is_some_and(|c| v.as_slice() <= c.as_slice())
                {
                    continue;
                }
                if exclude_set.is_some_and(|ex| ex.contains(v)) {
                    continue;
                }
                if !window.contains(v) {
                    let cost = v.len().saturating_add(48);
                    window.insert(v.clone());
                    window_bytes = window_bytes.saturating_add(cost);
                    while window.len() > 1 && window_bytes > budget {
                        if let Some(evicted) = window.pop_last() {
                            window_bytes =
                                window_bytes.saturating_sub(evicted.len().saturating_add(48));
                        }
                    }
                }
            }
        }

        if window.is_empty() {
            break;
        }
        let next_cursor = window.last().cloned();
        if let Some(base_blocks) = exclude_baseline_blocks {
            // Subtract any value in `window` that already appeared in the baseline for `(target_metric, target_label)`.
            for (tid, sid) in iter_block_ids(base_blocks) {
                if step & 0xff == 0 && should_abort() {
                    return Err("peer RPC deadline exceeded".to_owned());
                }
                step += 1;
                if read_series_if_metric(dirs, tid, sid, target_metric, &mut row_buf) != Some(true)
                {
                    continue;
                }
                for (k, v) in &row_buf {
                    if k == target_label {
                        window.remove(v);
                    }
                }
                if window.is_empty() {
                    break;
                }
            }
        }
        total_distinct = total_distinct.saturating_add(window.len() as u64);
        cursor = next_cursor;
    }

    Ok(total_distinct)
}

/// Bounded-workspace exact Initial-distribution attribution for one metric (0 pre-existing baseline).
fn compute_initial_metric_bounded(
    created_blocks: &BTreeMap<(TabletId, u64), u64>,
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    metric: &str,
    created_count: u64,
    workspace_budget_bytes: usize,
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<BTreeMap<String, (u64, u64)>, String> {
    let budget = workspace_budget_bytes.max(128);
    let mut row_buf: Vec<(String, Vec<u8>)> = Vec::new();
    let mut label_vals: BTreeMap<String, std::collections::HashSet<Vec<u8>>> = BTreeMap::new();
    let mut all_label_names: BTreeSet<String> = BTreeSet::new();
    let mut used_bytes: usize = 0;
    let mut spilled = false;

    for (step, (tid, sid)) in iter_block_ids(created_blocks).enumerate() {
        if step & 0xff == 0 && should_abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        if read_series_if_metric(dirs, tid, sid, metric, &mut row_buf) != Some(true) {
            continue;
        }
        for (k, v) in &row_buf {
            if !all_label_names.contains(k) {
                all_label_names.insert(k.clone());
            }
            if !spilled {
                let set = label_vals.entry(k.clone()).or_default();
                if !set.contains(v) {
                    used_bytes = used_bytes.saturating_add(v.len().saturating_add(48));
                    set.insert(v.clone());
                    if used_bytes > budget {
                        label_vals.clear();
                        spilled = true;
                    }
                }
            }
        }
    }

    let mut distinct_by_label: BTreeMap<String, u64> = BTreeMap::new();
    if !spilled {
        for (k, set) in label_vals {
            distinct_by_label.insert(k, set.len() as u64);
        }
    } else {
        for lname in &all_label_names {
            let d = count_distinct_values_bounded(
                created_blocks,
                dirs,
                metric,
                lname,
                None,
                None,
                budget,
                should_abort,
            )?;
            distinct_by_label.insert(lname.clone(), d);
        }
    }

    let changing: Vec<(String, u64)> = distinct_by_label
        .iter()
        .filter_map(|(k, &d)| (d > 1).then_some((k.clone(), 1)))
        .collect();
    let mut out = BTreeMap::new();
    if !changing.is_empty() && created_count > 0 {
        for (k, share) in distribute_proportional(created_count, &changing) {
            if share > 0 {
                let d = distinct_by_label.get(&k).copied().unwrap_or(1);
                out.insert(k, (share, d));
            }
        }
    }
    Ok(out)
}

type LabelAttrMap = BTreeMap<String, (u64, u64)>;

/// Bounded-workspace exact Established-baseline attribution for one metric (`baseline_count > 0`).
/// Fast-paths in RAM when baseline fits in `workspace / 2`; otherwise streams created batches
/// with exact baseline semi-join replay + bounded distinct-value cursor paging.
#[allow(clippy::too_many_arguments)]
fn compute_established_metric_bounded(
    baseline_blocks: &BTreeMap<(TabletId, u64), u64>,
    created_blocks: &BTreeMap<(TabletId, u64), u64>,
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    metric: &str,
    baseline_count: u64,
    workspace_budget_bytes: usize,
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<(LabelAttrMap, u64), String> {
    let budget = workspace_budget_bytes.max(256);
    let base_budget = (budget / 2).max(128);
    let distinct_budget = (budget / 3).max(128);
    let batch_byte_budget = (budget / 3).max(256);
    const MAX_BATCH_ROWS: usize = 2048;

    let mut row_buf: Vec<(String, Vec<u8>)> = Vec::new();
    let mut series_with_label: BTreeMap<String, u64> = BTreeMap::new();
    let mut base_vals: BTreeMap<String, std::collections::HashSet<Vec<u8>>> = BTreeMap::new();
    let mut base_bytes: usize = 0;
    let mut baseline_spilled = false;
    let mut step = 0usize;

    // Pass B1: compute exact `series_with_label` (mandatory labels) and try caching baseline values.
    for (tid, sid) in iter_block_ids(baseline_blocks) {
        if step & 0xff == 0 && should_abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        step += 1;
        if read_series_if_metric(dirs, tid, sid, metric, &mut row_buf) != Some(true) {
            continue;
        }
        for (k, v) in &row_buf {
            *series_with_label.entry(k.clone()).or_default() += 1;
            if !baseline_spilled {
                let set = base_vals.entry(k.clone()).or_default();
                if !set.contains(v) {
                    base_bytes = base_bytes.saturating_add(v.len().saturating_add(48));
                    set.insert(v.clone());
                    if base_bytes > base_budget {
                        base_vals.clear();
                        baseline_spilled = true;
                    }
                }
            }
        }
    }

    let mandatory: Vec<String> = series_with_label
        .into_iter()
        .filter_map(|(k, c)| (c == baseline_count).then_some(k))
        .collect();

    let mut combo_counts: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut recombination: u64 = 0;
    let mut distinct_new: BTreeMap<String, std::collections::HashSet<Vec<u8>>> = BTreeMap::new();
    let mut absent_seen: BTreeSet<String> = BTreeSet::new();
    let mut distinct_bytes: usize = 0;
    let mut distinct_spilled = false;

    if !baseline_spilled {
        // Fast path: baseline fits in workspace -> single streaming pass over created_blocks!
        for (tid, sid) in iter_block_ids(created_blocks) {
            if step & 0xff == 0 && should_abort() {
                return Err("peer RPC deadline exceeded".to_owned());
            }
            step += 1;
            if read_series_if_metric(dirs, tid, sid, metric, &mut row_buf) != Some(true) {
                continue;
            }
            let mut changed: Vec<String> = Vec::new();
            for (k, v) in &row_buf {
                let is_known = base_vals.get(k).is_some_and(|set| set.contains(v));
                if !is_known {
                    changed.push(k.clone());
                    if !distinct_spilled {
                        let set = distinct_new.entry(k.clone()).or_default();
                        if !set.contains(v) {
                            distinct_bytes =
                                distinct_bytes.saturating_add(v.len().saturating_add(48));
                            set.insert(v.clone());
                            if distinct_bytes > distinct_budget {
                                distinct_new.clear();
                                distinct_spilled = true;
                            }
                        }
                    }
                }
            }
            for m_lbl in &mandatory {
                if row_buf.binary_search_by(|(k, _)| k.cmp(m_lbl)).is_err() {
                    changed.push(m_lbl.clone());
                    absent_seen.insert(m_lbl.clone());
                }
            }
            changed.sort();
            changed.dedup();
            if changed.is_empty() {
                recombination = recombination.saturating_add(1);
            } else {
                *combo_counts.entry(changed).or_default() += 1;
            }
        }
    } else {
        // Bounded semi-join fallback: process created rows in bounded batches, replaying baseline_blocks
        // once per batch to classify every `(k, v)` with 100% exactness in bounded RAM.
        let mut batch: Vec<Vec<(String, Vec<u8>)>> = Vec::new();
        let mut batch_bytes: usize = 0;

        let mut flush_batch = |batch: &mut Vec<Vec<(String, Vec<u8>)>>,
                               step: &mut usize,
                               should_abort: &mut dyn FnMut() -> bool|
         -> Result<(), String> {
            if batch.is_empty() {
                return Ok(());
            }
            let mut probe: BTreeMap<String, std::collections::HashSet<Vec<u8>>> = BTreeMap::new();
            for row in batch.iter() {
                for (k, v) in row {
                    probe.entry(k.clone()).or_default().insert(v.clone());
                }
            }
            let mut in_baseline: BTreeMap<String, std::collections::HashSet<Vec<u8>>> =
                BTreeMap::new();
            let mut base_row: Vec<(String, Vec<u8>)> = Vec::new();
            for (btid, bsid) in iter_block_ids(baseline_blocks) {
                if *step & 0xff == 0 && should_abort() {
                    return Err("peer RPC deadline exceeded".to_owned());
                }
                *step += 1;
                if read_series_if_metric(dirs, btid, bsid, metric, &mut base_row) != Some(true) {
                    continue;
                }
                for (k, v) in &base_row {
                    if probe.get(k).is_some_and(|set| set.contains(v)) {
                        in_baseline.entry(k.clone()).or_default().insert(v.clone());
                    }
                }
            }
            for row in batch.drain(..) {
                let mut changed: Vec<String> = Vec::new();
                for (k, v) in &row {
                    let is_known = in_baseline.get(k).is_some_and(|set| set.contains(v));
                    if !is_known {
                        changed.push(k.clone());
                        if !distinct_spilled {
                            let set = distinct_new.entry(k.clone()).or_default();
                            if !set.contains(v) {
                                distinct_bytes =
                                    distinct_bytes.saturating_add(v.len().saturating_add(48));
                                set.insert(v.clone());
                                if distinct_bytes > distinct_budget {
                                    distinct_new.clear();
                                    distinct_spilled = true;
                                }
                            }
                        }
                    }
                }
                for m_lbl in &mandatory {
                    if row.binary_search_by(|(k, _)| k.cmp(m_lbl)).is_err() {
                        changed.push(m_lbl.clone());
                        absent_seen.insert(m_lbl.clone());
                    }
                }
                changed.sort();
                changed.dedup();
                if changed.is_empty() {
                    recombination = recombination.saturating_add(1);
                } else {
                    *combo_counts.entry(changed).or_default() += 1;
                }
            }
            Ok(())
        };

        for (tid, sid) in iter_block_ids(created_blocks) {
            if step & 0xff == 0 && should_abort() {
                return Err("peer RPC deadline exceeded".to_owned());
            }
            step += 1;
            if read_series_if_metric(dirs, tid, sid, metric, &mut row_buf) != Some(true) {
                continue;
            }
            let row_cost: usize = row_buf
                .iter()
                .map(|(k, v)| k.len().saturating_add(v.len()).saturating_add(48))
                .sum::<usize>()
                .max(64);
            if !batch.is_empty()
                && (batch.len() >= MAX_BATCH_ROWS
                    || batch_bytes.saturating_add(row_cost) > batch_byte_budget)
            {
                flush_batch(&mut batch, &mut step, should_abort)?;
                batch_bytes = 0;
            }
            batch.push(std::mem::take(&mut row_buf));
            batch_bytes = batch_bytes.saturating_add(row_cost);
        }
        flush_batch(&mut batch, &mut step, should_abort)?;
    }

    // Allocate votes ONCE across all aggregated `(changed_set, count)` combos (exact largest-remainder).
    let mut votes_by_label: BTreeMap<String, u64> = BTreeMap::new();
    for (combo, count) in combo_counts {
        let weights: Vec<(String, u64)> = combo.into_iter().map(|l| (l, 1)).collect();
        for (lbl, share) in distribute_proportional(count, &weights) {
            *votes_by_label.entry(lbl).or_default() += share;
        }
    }

    let mut out = BTreeMap::new();
    for (lbl, attributed) in votes_by_label {
        if attributed == 0 {
            continue;
        }
        let absent_bonus = u64::from(absent_seen.contains(&lbl));
        let distinct = if !distinct_spilled {
            let val_cnt = distinct_new.get(&lbl).map_or(0, |s| s.len() as u64);
            val_cnt.saturating_add(absent_bonus)
        } else if !baseline_spilled {
            let ex = base_vals.get(&lbl);
            let val_cnt = count_distinct_values_bounded(
                created_blocks,
                dirs,
                metric,
                &lbl,
                ex,
                None,
                distinct_budget,
                should_abort,
            )?;
            val_cnt.saturating_add(absent_bonus)
        } else {
            let val_cnt = count_distinct_values_bounded(
                created_blocks,
                dirs,
                metric,
                &lbl,
                None,
                Some(baseline_blocks),
                distinct_budget,
                should_abort,
            )?;
            val_cnt.saturating_add(absent_bonus)
        };
        out.insert(lbl, (attributed, distinct.max(1)));
    }

    Ok((out, recombination))
}

/// Computes exact local-node 15-minute confirmed attribution for a single scope directly from
/// compact block bitmasks + frozen `ReplicaSeriesDirectory` snapshots inside a bounded RAM workspace.
/// Never degrades or skips by ID count; preserves honest incomplete reporting for real gaps.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_local_scope_15m_attribution_bounded(
    blocks: &ScopeWindowBlocks,
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    continuous_since_ms: i64,
    bucket_start_ms: i64,
    missing_dir_initial: bool,
    governance_enabled: bool,
    workspace_budget_bytes: usize,
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<LocalScope15mAttribution, String> {
    if !governance_enabled {
        return Ok(LocalScope15mAttribution {
            incomplete_reason: Some("governance_disabled"),
            ..Default::default()
        });
    }
    let mut metric_new_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut missing_dir = missing_dir_initial;
    let mut step = 0usize;

    for (tid, sid) in iter_block_ids(&blocks.created_blocks) {
        if step & 0xff == 0 && should_abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        step += 1;
        if let Some(metric) = series_metric_name(dirs, tid, sid) {
            *metric_new_counts.entry(metric).or_default() += 1;
        } else {
            missing_dir = true;
        }
    }

    let confirmed_15m_total: u64 = metric_new_counts.values().sum();
    if blocks.budget_incomplete {
        return Ok(LocalScope15mAttribution {
            confirmed_15m_total,
            metric_new_counts,
            incomplete_reason: Some("budget_overflow"),
            ..Default::default()
        });
    }
    if missing_dir {
        return Ok(LocalScope15mAttribution {
            confirmed_15m_total,
            metric_new_counts,
            incomplete_reason: Some("missing_directory"),
            ..Default::default()
        });
    }
    if confirmed_15m_total == 0 {
        return Ok(LocalScope15mAttribution {
            confirmed_15m_total: 0,
            metric_new_counts,
            ..Default::default()
        });
    }

    let mut metric_baseline_counts: BTreeMap<String, u64> = BTreeMap::new();
    for (tid, sid) in iter_block_ids(&blocks.baseline_blocks) {
        if step & 0xff == 0 && should_abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        step += 1;
        if let Some(metric) = series_metric_name(dirs, tid, sid) {
            if metric_new_counts.contains_key(&metric) {
                *metric_baseline_counts.entry(metric).or_default() += 1;
            }
        } else {
            missing_dir = true;
        }
    }
    if missing_dir {
        return Ok(LocalScope15mAttribution {
            confirmed_15m_total,
            metric_new_counts,
            incomplete_reason: Some("missing_directory"),
            ..Default::default()
        });
    }

    let history_continuous = continuous_since_ms <= bucket_start_ms;
    for metric in metric_new_counts.keys() {
        let has_baseline = metric_baseline_counts.get(metric).copied().unwrap_or(0) > 0;
        if has_baseline && !history_continuous {
            return Ok(LocalScope15mAttribution {
                confirmed_15m_total,
                metric_new_counts,
                by_label: BTreeMap::new(),
                recombination: 0,
                incomplete_reason: Some("history_gap"),
            });
        }
    }

    let mut by_label: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut recombination: u64 = 0;

    for (metric, &m_created) in &metric_new_counts {
        let base_cnt = metric_baseline_counts.get(metric).copied().unwrap_or(0);
        if base_cnt == 0 {
            let m_labels = compute_initial_metric_bounded(
                &blocks.created_blocks,
                dirs,
                metric,
                m_created,
                workspace_budget_bytes,
                should_abort,
            )?;
            for (lname, (share, distinct)) in m_labels {
                let entry = by_label.entry(lname).or_default();
                entry.0 = entry.0.saturating_add(share);
                entry.1 = entry.1.saturating_add(distinct);
            }
        } else {
            let (m_labels, m_recomb) = compute_established_metric_bounded(
                &blocks.baseline_blocks,
                &blocks.created_blocks,
                dirs,
                metric,
                base_cnt,
                workspace_budget_bytes,
                should_abort,
            )?;
            recombination = recombination.saturating_add(m_recomb);
            for (lname, (attr, distinct)) in m_labels {
                let entry = by_label.entry(lname).or_default();
                entry.0 = entry.0.saturating_add(attr);
                entry.1 = entry.1.saturating_add(distinct);
            }
        }
    }

    Ok(LocalScope15mAttribution {
        confirmed_15m_total,
        metric_new_counts,
        by_label,
        recombination,
        incomplete_reason: None,
    })
}

/// Computes exact local-node 15-minute confirmed attribution for `scope` using the identical B1
/// baseline-relative engine (`attribute_metric_exact`) as `/api/v1/status/cardinality`.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_local_scope_15m_attribution(
    scope: ScopeId,
    baselines: &BTreeMap<(u32, String), MetricBaselineSummary>,
    created_tuples: &[SeriesLabelTuple],
    continuous_since_ms: i64,
    bucket_start_ms: i64,
    budget_incomplete: bool,
    missing_dir: bool,
    decode_overflow: bool,
    governance_enabled: bool,
) -> LocalScope15mAttribution {
    if !governance_enabled {
        return LocalScope15mAttribution {
            incomplete_reason: Some("governance_disabled"),
            ..Default::default()
        };
    }
    let mut created_by_metric: BTreeMap<String, Vec<SeriesLabelTuple>> = BTreeMap::new();
    let mut metric_new_counts: BTreeMap<String, u64> = BTreeMap::new();
    for tuple in created_tuples {
        if tuple.scope_id != scope.0 {
            continue;
        }
        *metric_new_counts.entry(tuple.metric.clone()).or_default() += 1;
        created_by_metric
            .entry(tuple.metric.clone())
            .or_default()
            .push(tuple.clone());
    }
    let confirmed_15m_total: u64 = metric_new_counts.values().sum();
    if budget_incomplete {
        return LocalScope15mAttribution {
            confirmed_15m_total,
            metric_new_counts,
            incomplete_reason: Some("budget_overflow"),
            ..Default::default()
        };
    }
    if missing_dir {
        return LocalScope15mAttribution {
            confirmed_15m_total,
            metric_new_counts,
            incomplete_reason: Some("missing_directory"),
            ..Default::default()
        };
    }
    if decode_overflow {
        return LocalScope15mAttribution {
            confirmed_15m_total,
            metric_new_counts,
            incomplete_reason: Some("decode_budget_exceeded"),
            ..Default::default()
        };
    }
    if confirmed_15m_total == 0 {
        return LocalScope15mAttribution {
            confirmed_15m_total: 0,
            metric_new_counts,
            ..Default::default()
        };
    }

    let history_continuous = continuous_since_ms <= bucket_start_ms;
    let mut by_label: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    let mut recombination: u64 = 0;
    let mut any_incomplete = false;

    for (metric, tuples) in &created_by_metric {
        let baseline = baselines.get(&(scope.0, metric.clone()));
        let has_baseline = baseline.is_some_and(|b| b.baseline_series_count > 0);
        // Same rule as `build_cluster_exact_attribution_and_coverage`: continuous history covers
        // established baselines; brand-new clusters with 0 pre-existing baseline series are Initial;
        // restarted nodes with recovered pre-existing series (`has_baseline && !history_continuous`)
        // are Incomplete and must NEVER fabricate shares.
        let effective_complete = history_continuous || !has_baseline;
        let attr = attribute_metric_exact(baseline, effective_complete, tuples);
        recombination = recombination.saturating_add(attr.recombination);
        match attr.baseline_kind {
            BaselineKind::Established => {
                for (lname, &attributed) in &attr.by_label_churn {
                    if attributed == 0 {
                        continue;
                    }
                    let distinct = attr
                        .distinct_new_values_by_label
                        .get(lname)
                        .copied()
                        .unwrap_or(1);
                    let entry = by_label.entry(lname.clone()).or_default();
                    entry.0 = entry.0.saturating_add(attributed);
                    entry.1 = entry.1.saturating_add(distinct);
                }
            }
            BaselineKind::Initial => {
                for (lname, &share) in &attr.initial_distribution {
                    if share == 0 {
                        continue;
                    }
                    let distinct = attr
                        .distinct_new_values_by_label
                        .get(lname)
                        .copied()
                        .unwrap_or(1);
                    let entry = by_label.entry(lname.clone()).or_default();
                    entry.0 = entry.0.saturating_add(share);
                    entry.1 = entry.1.saturating_add(distinct);
                }
            }
            BaselineKind::Incomplete => {
                any_incomplete = true;
            }
        }
    }

    if any_incomplete {
        return LocalScope15mAttribution {
            confirmed_15m_total,
            metric_new_counts,
            by_label: BTreeMap::new(),
            recombination,
            incomplete_reason: Some("history_gap"),
        };
    }

    LocalScope15mAttribution {
        confirmed_15m_total,
        metric_new_counts,
        by_label,
        recombination,
        incomplete_reason: None,
    }
}

/// Shard-vs-cluster budget context for tenant-safe 429 explanations (W8 Step 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ShardQuotaExplanation {
    pub shard_limit: u64,
    pub cluster_limit: u64,
    pub shard_burst: u64,
    pub cluster_burst: u64,
    pub shard_refill_per_hour: u64,
    pub cluster_refill_per_hour: u64,
}

impl GovernanceState {
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            registry: SchemaRegistry::default(),
            churn: ChurnWindowTracker::default(),
            minute_log: MinuteDeltaLog::default(),
            quota_rejections: 0,
            hot_cache: GovernanceHotCache::default(),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn with_memory_target(enabled: bool, memory_target_bytes: usize) -> Self {
        Self {
            enabled,
            registry: SchemaRegistry::default(),
            churn: ChurnWindowTracker::default(),
            minute_log: MinuteDeltaLog::with_budget(GovernancePageBudget::new(memory_target_bytes)),
            quota_rejections: 0,
            hot_cache: GovernanceHotCache::default(),
        }
    }

    /// Hoists epoch sync and `(minute, scope)` `ScopeChurnBucket` lookup ONCE per `settle_with_labels` batch,
    /// returning disjoint mutable references to all governance sub-components needed in the inner loop.
    #[inline]
    pub(crate) fn begin_settled_batch(
        &mut self,
        scope: ScopeId,
        minute: i64,
        need_bucket: bool,
    ) -> (
        &mut SchemaRegistry,
        &mut GovernanceHotCache,
        Option<&mut ScopeChurnBucket>,
        &mut FastHashMap<ScopeId, i64>,
        &mut MinuteDeltaLog,
    ) {
        self.hot_cache
            .sync_epochs(self.registry.recycle_epoch, self.churn.prune_epoch);
        let scope_bucket = if need_bucket {
            Some(
                self.churn
                    .buckets
                    .entry(minute)
                    .or_default()
                    .by_scope
                    .entry(scope)
                    .or_default(),
            )
        } else {
            None
        };
        (
            &mut self.registry,
            &mut self.hot_cache,
            scope_bucket,
            &mut self.churn.label_overflow_minute,
            &mut self.minute_log,
        )
    }

    /// Zero-BTreeMap, zero-HashMap(scope), zero-metric-string-hash hot path called per series inside
    /// `settle_with_labels` using references hoisted by `begin_settled_batch`.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_settled_series_in_batch(
        registry: &mut SchemaRegistry,
        hot_cache: &mut GovernanceHotCache,
        scope_bucket: Option<&mut ScopeChurnBucket>,
        label_overflow_minute: &mut FastHashMap<ScopeId, i64>,
        scope: ScopeId,
        minute: i64,
        packed: &[u8],
        need_schema: bool,
        record_churn: bool,
        batch_full_hits: &mut u64,
    ) -> Option<u32> {
        if !need_schema && !record_churn {
            return None;
        }

        // Ultra-fast path: persistent `label_slots` already populated!
        let n_slots = hot_cache.label_slots.len();
        if n_slots > 0 && n_slots <= MAX_STACK_LABELS {
            let mut metric_bytes: &[u8] = UNKNOWN_METRIC.as_bytes();
            let mut pos = 0usize;
            let mut matched = true;
            let mut same_val_mask = 0u64;
            hot_cache.scratch_changed.clear();

            for (k_bytes, v_bytes) in PackedLabelBytesIter::new(packed) {
                if k_bytes == b"__name__" {
                    metric_bytes = v_bytes;
                    continue;
                }
                if pos < n_slots {
                    let slot = &hot_cache.label_slots[pos];
                    if slot.name.as_ref() == k_bytes {
                        if slot.val.as_ref() == v_bytes {
                            same_val_mask |= 1u64 << pos;
                        } else if record_churn {
                            let h = deterministic_hash64(v_bytes);
                            hot_cache.scratch_changed.push((pos, slot.lid, h));
                        }
                        pos += 1;
                        continue;
                    }
                }
                matched = false;
                break;
            }

            if matched && pos == n_slots {
                // Find cached `(scope, metric_bytes)` slot (<= 64 entries, typically 5..10).
                let mut m_idx: Option<usize> = None;
                for (i, m) in hot_cache.metrics.iter().enumerate() {
                    if m.scope == scope && m.metric_bytes.as_ref() == metric_bytes {
                        m_idx = Some(i);
                        break;
                    }
                }

                // Resolve schema_id on hit in O(1)!
                let schema_id = if need_schema {
                    if let Some(i) = m_idx {
                        let sid = hot_cache.metrics[i].schema_id;
                        if sid != 0 {
                            Some(sid)
                        } else {
                            let s = registry.intern_from_packed(scope, packed);
                            hot_cache.metrics[i].schema_id = s;
                            Some(s)
                        }
                    } else {
                        let m_str = std::str::from_utf8(metric_bytes).unwrap_or(UNKNOWN_METRIC);
                        let hash =
                            SchemaRegistry::schema_hash(scope, m_str, &hot_cache.sorted_lids);
                        let sid = registry
                            .lookup_existing_schema(scope, m_str, &hot_cache.sorted_lids, hash)
                            .unwrap_or_else(|| registry.intern_from_packed(scope, packed));
                        Some(sid)
                    }
                } else {
                    None
                };

                if !record_churn {
                    return schema_id;
                }
                let Some(scope_bucket) = scope_bucket else {
                    return schema_id;
                };

                // Check if this metric already has ALL `same_val_mask` static hashes inserted for `minute`,
                // AND `by_label` already has ALL `same_val_mask` static hashes inserted for `(scope, minute)`!
                let by_lbl_ready = hot_cache.by_label_scope == scope
                    && hot_cache.by_label_minute == minute
                    && (hot_cache.by_label_static_mask & same_val_mask) == same_val_mask;
                let metric_ready = m_idx.is_some_and(|i| {
                    let m = &hot_cache.metrics[i];
                    m.minute == minute && (m.seen_static_mask & same_val_mask) == same_val_mask
                });

                if let Some(i) = m_idx.filter(|_| by_lbl_ready && metric_ready) {
                    let b_idx = hot_cache.metrics[i].bucket_idx;
                    scope_bucket.new_series += 1;
                    if let Some((_, metric_entry)) = scope_bucket.named_metrics.get_mut(b_idx) {
                        metric_entry.new_series += 1;
                        for &(hint, lid, vhash) in &hot_cache.scratch_changed {
                            if let Some(sk) = metric_entry.label_values.get_mut_hint(lid, hint) {
                                sk.insert_hash(vhash);
                            } else {
                                let mut sk = ValueSketch::default();
                                sk.insert_hash(vhash);
                                metric_entry.label_values.insert(lid, sk);
                                registry.inc_churn_ref(lid);
                            }
                        }
                    } else if let Some(ovf) = &mut scope_bucket.overflow_metric {
                        scope_bucket.overflow_new_series += 1;
                        ovf.new_series += 1;
                    }
                    // ONLY update changing labels' ValueSketches in `by_label`; batch ALL `new_series` adds!
                    for &(hint, lid, vhash) in &hot_cache.scratch_changed {
                        if let Some(lbl) = scope_bucket.by_label.get_mut_hint(lid, hint) {
                            lbl.values.insert_hash(vhash);
                        } else {
                            let mut lbl = LabelChurnBucket {
                                new_series: 0,
                                values: ValueSketch::default(),
                            };
                            lbl.values.insert_hash(vhash);
                            scope_bucket.by_label.insert(lid, lbl);
                            registry.inc_churn_ref(lid);
                        }
                    }
                    *batch_full_hits += 1;
                    return schema_id;
                }

                // First time seeing this metric (or new minute/scope) with matching label names:
                // build `scratch_pairs` using cached static `vhash`es + `scratch_changed` and seed cache!
                hot_cache.scratch_pairs.clear();
                let mut ch_idx = 0usize;
                for (p, slot) in hot_cache.label_slots.iter().enumerate() {
                    if (same_val_mask & (1u64 << p)) != 0 {
                        hot_cache.scratch_pairs.push((slot.lid, slot.vhash));
                    } else {
                        let (_, lid, h) = hot_cache.scratch_changed[ch_idx];
                        ch_idx += 1;
                        hot_cache.scratch_pairs.push((lid, h));
                    }
                }
                let m_str_owned: Option<Box<str>> = if m_idx.is_none() {
                    Some(
                        std::str::from_utf8(metric_bytes)
                            .unwrap_or(UNKNOWN_METRIC)
                            .into(),
                    )
                } else {
                    None
                };
                let metric_ref: &str = match m_idx {
                    Some(i) => &hot_cache.metrics[i].metric_str,
                    None => m_str_owned.as_deref().unwrap_or(UNKNOWN_METRIC),
                };
                let b_idx = ChurnWindowTracker::record_into_scope_bucket(
                    scope_bucket,
                    registry,
                    metric_ref,
                    &hot_cache.scratch_pairs,
                    0,
                    0,
                )
                .unwrap_or(usize::MAX);
                if hot_cache.by_label_scope == scope && hot_cache.by_label_minute == minute {
                    hot_cache.by_label_static_mask |= same_val_mask;
                } else {
                    hot_cache.by_label_scope = scope;
                    hot_cache.by_label_minute = minute;
                    hot_cache.by_label_static_mask = same_val_mask;
                }
                if let Some(i) = m_idx {
                    let slot = &mut hot_cache.metrics[i];
                    if slot.minute == minute {
                        slot.seen_static_mask |= same_val_mask;
                    } else {
                        slot.minute = minute;
                        slot.seen_static_mask = same_val_mask;
                    }
                    slot.bucket_idx = b_idx;
                    if let Some(sid) = schema_id {
                        if slot.schema_id == 0 {
                            slot.schema_id = sid;
                        }
                    }
                } else if hot_cache.metrics.len() < HOT_METRIC_CACHE_SLOTS {
                    hot_cache.metrics.push(HotMetricSlot {
                        scope,
                        metric_bytes: metric_bytes.into(),
                        metric_str: m_str_owned.unwrap_or_else(|| UNKNOWN_METRIC.into()),
                        schema_id: schema_id.unwrap_or(0),
                        minute,
                        seen_static_mask: same_val_mask,
                        bucket_idx: b_idx,
                    });
                }
                return schema_id;
            }
        }

        // General / cold-seed path (runs on first series or non-matching label schema).
        let mut metric_bytes: &[u8] = UNKNOWN_METRIC.as_bytes();
        let mut metric = UNKNOWN_METRIC;
        hot_cache.scratch_pairs.clear();
        hot_cache.scratch_ids.clear();
        let mut missing_any_label = false;
        let mut label_overflowed = false;
        let seed_slots = hot_cache.label_slots.is_empty() && record_churn;

        for (k_bytes, v_bytes) in PackedLabelBytesIter::new(packed) {
            if k_bytes == b"__name__" {
                metric_bytes = v_bytes;
                if let Ok(m) = std::str::from_utf8(v_bytes) {
                    metric = m;
                }
                continue;
            }
            let Ok(name) = std::str::from_utf8(k_bytes) else {
                continue;
            };
            let lid = if let Some(&id) = registry.label_name_ids.get(name) {
                Some(id)
            } else {
                missing_any_label = true;
                if record_churn {
                    registry.intern_label_name_for_scope(scope, name)
                } else {
                    None
                }
            };
            if let Some(id) = lid {
                if need_schema {
                    if hot_cache.scratch_ids.len() < MAX_CONTRACT_LABELS {
                        hot_cache.scratch_ids.push(id);
                    } else {
                        missing_any_label = true;
                    }
                }
                if record_churn {
                    if hot_cache.scratch_pairs.len() < MAX_CONTRACT_LABELS {
                        let h = deterministic_hash64(v_bytes);
                        hot_cache.scratch_pairs.push((id, h));
                    } else {
                        label_overflowed = true;
                    }
                }
            } else {
                missing_any_label = true;
                if record_churn {
                    label_overflowed = true;
                }
            }
        }

        let schema_id = if need_schema {
            if !missing_any_label {
                hot_cache.scratch_ids.sort_unstable();
                hot_cache.scratch_ids.dedup();
                let hash = SchemaRegistry::schema_hash(scope, metric, &hot_cache.scratch_ids);
                let sid = registry
                    .lookup_existing_schema(scope, metric, &hot_cache.scratch_ids, hash)
                    .unwrap_or_else(|| registry.intern_from_packed(scope, packed));
                Some(sid)
            } else {
                Some(registry.intern_from_packed(scope, packed))
            }
        } else {
            None
        };

        if record_churn {
            if label_overflowed {
                let entry = label_overflow_minute.entry(scope).or_insert(minute);
                if minute > *entry {
                    *entry = minute;
                }
            }
            if let Some(scope_bucket) = scope_bucket {
                let b_idx = ChurnWindowTracker::record_into_scope_bucket(
                    scope_bucket,
                    registry,
                    metric,
                    &hot_cache.scratch_pairs,
                    0,
                    0,
                )
                .unwrap_or(usize::MAX);
                // Seed persistent `label_slots` once from the first clean series (<= 64 labels).
                if seed_slots
                    && !label_overflowed
                    && !hot_cache.scratch_pairs.is_empty()
                    && hot_cache.scratch_pairs.len() <= MAX_STACK_LABELS
                {
                    let mut pair_idx = 0usize;
                    let mut ok = true;
                    for (k_bytes, v_bytes) in PackedLabelBytesIter::new(packed) {
                        if k_bytes == b"__name__" {
                            continue;
                        }
                        if let Some(&(lid, vhash)) = hot_cache.scratch_pairs.get(pair_idx) {
                            hot_cache.label_slots.push(HotLabelSlot {
                                name: k_bytes.into(),
                                val: v_bytes.into(),
                                lid,
                                vhash,
                            });
                            pair_idx += 1;
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if ok && pair_idx == hot_cache.scratch_pairs.len() {
                        let mut lids: Vec<u32> =
                            hot_cache.label_slots.iter().map(|s| s.lid).collect();
                        lids.sort_unstable();
                        lids.dedup();
                        hot_cache.sorted_lids = lids;
                        let all_bits = if pair_idx == 64 {
                            u64::MAX
                        } else {
                            (1u64 << pair_idx) - 1
                        };
                        hot_cache.by_label_scope = scope;
                        hot_cache.by_label_minute = minute;
                        hot_cache.by_label_static_mask = all_bits;
                        hot_cache.metrics.push(HotMetricSlot {
                            scope,
                            metric_bytes: metric_bytes.into(),
                            metric_str: metric.into(),
                            schema_id: schema_id.unwrap_or(0),
                            minute,
                            seen_static_mask: all_bits,
                            bucket_idx: b_idx,
                        });
                    } else {
                        hot_cache.label_slots.clear();
                    }
                }
            }
        }
        schema_id
    }

    /// Flushes deferred `by_label[pos].new_series += batch_full_hits` directly on the hoisted `ScopeChurnBucket`.
    #[inline]
    pub(crate) fn flush_settled_batch_counts_in_bucket(
        scope_bucket: &mut ScopeChurnBucket,
        hot_cache: &GovernanceHotCache,
        batch_full_hits: u64,
    ) {
        if batch_full_hits == 0 {
            return;
        }
        for (hint, slot) in hot_cache.label_slots.iter().enumerate() {
            if let Some(lbl) = scope_bucket.by_label.get_mut_hint(slot.lid, hint) {
                lbl.new_series += batch_full_hits;
            }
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
        self.churn.prune(now_minute, &mut self.registry);
        self.snapshot_read_only(wall_ms, window_ms, active_by_scope, scope_filter, true)
    }

    pub(crate) fn snapshot_read_only(
        &self,
        wall_ms: i64,
        window_ms: i64,
        active_by_scope: &FastHashMap<ScopeId, u64>,
        scope_filter: Option<&BTreeSet<ScopeId>>,
        include_metric_label_sketches: bool,
    ) -> NodeGovernanceSnapshot {
        let now_minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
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
        for schema in self.registry.schemas.values() {
            if schema.active_series == 0 || !allowed(schema.scope) {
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
                active_series: schema.active_series,
            });
        }

        // Merge churn buckets across `[now_minute - window_buckets + 1, now_minute]`.
        let window_buckets = (window_ms.max(CHURN_BUCKET_MS) + CHURN_BUCKET_MS - 1)
            .div_euclid(CHURN_BUCKET_MS)
            .clamp(1, MAX_CHURN_BUCKETS);
        let min_minute = now_minute.saturating_sub(window_buckets - 1);

        struct MergedScope {
            new_series: u64,
            overflow_new_series: u64,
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
                    overflow_new_series: 0,
                    metrics: BTreeMap::new(),
                    labels: BTreeMap::new(),
                });
                entry.new_series += sb.new_series;
                entry.overflow_new_series += sb.overflow_new_series;
                for (metric, mb) in &sb.named_metrics {
                    let (m_new, m_lbls) = entry
                        .metrics
                        .entry(metric.to_string())
                        .or_insert_with(|| (0, BTreeMap::new()));
                    *m_new += mb.new_series;
                    if include_metric_label_sketches {
                        mb.label_values.for_each(|lid, sk| {
                            if let Some(lname) = self.registry.label_name(lid) {
                                m_lbls.entry(lname.to_owned()).or_default().merge(sk);
                            }
                        });
                    }
                }
                sb.by_label.for_each(|lid, lb| {
                    if let Some(lname) = self.registry.label_name(lid) {
                        let (l_new, l_sk) = entry
                            .labels
                            .entry(lname.to_owned())
                            .or_insert_with(|| (0, ValueSketch::default()));
                        *l_new += lb.new_series;
                        l_sk.merge(&lb.values);
                    }
                });
            }
        }

        let churn_scopes = merged
            .into_iter()
            .map(|(scope_id, ms)| ScopeChurnSnapshot {
                scope_id,
                new_series: ms.new_series,
                overflow_new_series: ms.overflow_new_series,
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
            ..NodeGovernanceSnapshot::default()
        }
    }

    /// Builds a tenant-safe, actionable HTTP 429 explanation naming the exact tripped quota
    /// and top contributing metrics + changing labels (combining tracked scope state and the
    /// offending batch's own labels). Never exposes raw `ScopeId` or sibling scope names.
    #[cfg(test)]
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
        self.explain_quota_exceeded_with_shard(
            scope,
            route_key,
            tenant_namespace,
            dimension,
            limit,
            observed,
            limits,
            rate_estimate,
            None,
            batch_packed_labels,
            wall_ms,
        )
    }

    /// Returns `true` if this node already holds confirmed active or 15m-window state for `scope`.
    pub(crate) fn has_confirmed_scope_state(&self, scope: ScopeId, wall_ms: i64) -> bool {
        if self
            .registry
            .schemas
            .values()
            .any(|s| s.active_series > 0 && s.scope == scope)
        {
            return true;
        }
        let now_minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        let min_minute = now_minute.saturating_sub(14);
        self.churn
            .buckets
            .range(min_minute..=now_minute)
            .any(|(_, b)| b.by_scope.get(&scope).is_some_and(|sb| sb.new_series > 0))
    }

    /// Shard-aware variant of [`Self::explain_quota_exceeded`] that explicitly distinguishes
    /// local shard budgets from cluster-wide configured limits while preserving tenant isolation.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn explain_quota_exceeded_with_shard(
        &mut self,
        scope: ScopeId,
        route_key: &str,
        tenant_namespace: Option<&str>,
        dimension: QuotaDimension,
        limit: u64,
        observed: u64,
        limits: QuotaLimits,
        rate_estimate: Option<hourwing_router::CardinalityRateEstimate>,
        shard_ctx: Option<ShardQuotaExplanation>,
        batch_packed_labels: &[&[u8]],
        wall_ms: i64,
    ) -> String {
        self.explain_quota_exceeded_exact(
            scope,
            route_key,
            tenant_namespace,
            dimension,
            limit,
            observed,
            limits,
            rate_estimate,
            shard_ctx,
            batch_packed_labels,
            wall_ms,
            None,
            None,
        )
    }

    /// Exact local-node variant of [`Self::explain_quota_exceeded_with_shard`] that consumes
    /// off-lock B1 baseline-relative attribution (`exact_local`) and explicitly declares the
    /// rejecting storage node scope, 15m window, and confirmed denominator.
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn explain_quota_exceeded_exact(
        &self,
        scope: ScopeId,
        route_key: &str,
        tenant_namespace: Option<&str>,
        dimension: QuotaDimension,
        limit: u64,
        observed: u64,
        limits: QuotaLimits,
        rate_estimate: Option<hourwing_router::CardinalityRateEstimate>,
        shard_ctx: Option<ShardQuotaExplanation>,
        batch_packed_labels: &[&[u8]],
        wall_ms: i64,
        local_node_id: Option<u64>,
        exact_local: Option<&LocalScope15mAttribution>,
    ) -> String {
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

        // Gather ONLY confirmed scope metric counts & confirmed 15m churn buckets (authorized scope only).
        // Never mix the rejected batch into confirmed contributor metrics or churn shares (W8(b)).
        let mut metric_counts: BTreeMap<String, u64> = BTreeMap::new();
        let mut confirmed_by_metric: BTreeMap<String, (u64, BTreeMap<String, ValueSketch>)> =
            BTreeMap::new();
        let mut confirmed_label_distinct: BTreeMap<String, ValueSketch> = BTreeMap::new();
        let mut confirmed_15m_total: u64 = 0;
        let mut confirmed_15m_overflow: u64 = 0;

        if dimension == QuotaDimension::ActiveSeries {
            for schema in self.registry.schemas.values() {
                if schema.active_series > 0 && schema.scope == scope {
                    *metric_counts.entry(schema.metric.to_string()).or_default() +=
                        schema.active_series;
                }
            }
        }

        // Merge confirmed recent 15m churn window for this scope.
        let now_minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        let min_minute = now_minute.saturating_sub(14);
        for (_, bucket) in self.churn.buckets.range(min_minute..=now_minute) {
            if let Some(sb) = bucket.by_scope.get(&scope) {
                confirmed_15m_total = confirmed_15m_total.saturating_add(sb.new_series);
                confirmed_15m_overflow =
                    confirmed_15m_overflow.saturating_add(sb.overflow_new_series);
                for (m, mb) in &sb.named_metrics {
                    if dimension == QuotaDimension::NewSeriesRate {
                        *metric_counts.entry(m.to_string()).or_default() += mb.new_series;
                    }
                    let (m_new, lmap) = confirmed_by_metric
                        .entry(m.to_string())
                        .or_insert_with(|| (0, BTreeMap::new()));
                    *m_new = m_new.saturating_add(mb.new_series);
                    mb.label_values.for_each(|lid, sk| {
                        if let Some(lname) = self.registry.label_name(lid) {
                            lmap.entry(lname.to_owned()).or_default().merge(sk);
                        }
                    });
                }
                sb.by_label.for_each(|lid, lb| {
                    if let Some(lname) = self.registry.label_name(lid) {
                        confirmed_label_distinct
                            .entry(lname.to_owned())
                            .or_default()
                            .merge(&lb.values);
                    }
                });
            }
        }

        // When exact off-lock local attribution is available, use its exact confirmed 15m total
        // and metric counts for NewSeriesRate so denominator and numerator share one exact source.
        let effective_15m_total = match exact_local {
            Some(local) if local.incomplete_reason.is_none() => local.confirmed_15m_total,
            Some(local) if local.confirmed_15m_total > 0 => local.confirmed_15m_total,
            _ => confirmed_15m_total,
        };
        if dimension == QuotaDimension::NewSeriesRate {
            if let Some(local) = exact_local {
                if !local.metric_new_counts.is_empty() {
                    metric_counts = local.metric_new_counts.clone();
                }
            }
        }

        // Fall back to confirmed 15m metric counts only if active schema table is empty while
        // confirmed 15m churn exists (e.g., schema table overflow).
        if metric_counts.is_empty() && !confirmed_by_metric.is_empty() {
            for (m, (cnt, _)) in &confirmed_by_metric {
                if *cnt > 0 {
                    metric_counts.insert(m.clone(), *cnt);
                }
            }
        }

        let has_confirmed_state = !metric_counts.is_empty() || effective_15m_total > 0;

        let mut top_metrics: Vec<(String, u64)> = metric_counts.into_iter().collect();
        top_metrics.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        top_metrics.truncate(3);

        // Compute top changing labels strictly from verified baseline-relative attribution.
        // Never equal-split a multi-changing-label metric without a verified baseline!
        let mut changing: Vec<(String, u64, u64)> = Vec::new();
        let mut incomplete_reason: Option<&'static str> = None;
        let mut recombination_15m: u64 = 0;

        if has_confirmed_state {
            if let Some(local) = exact_local {
                recombination_15m = local.recombination;
                if let Some(reason) = local.incomplete_reason {
                    incomplete_reason = Some(reason);
                } else {
                    changing = local
                        .by_label
                        .iter()
                        .filter_map(|(name, &(attributed, distinct))| {
                            (attributed > 0).then_some((name.clone(), distinct.max(1), attributed))
                        })
                        .collect();
                }
            } else if effective_15m_total > 0 {
                // Direct fallback (e.g. unit test without ReplicaSeriesDirectory): only allow
                // unambiguous single-changing-label metrics; refuse to equal-split multi-label
                // metrics when baseline truth is unavailable.
                let mut confirmed_attr_by_label: BTreeMap<String, u64> = BTreeMap::new();
                let mut ambiguous_multi_label = false;
                for (m_new, lmap) in confirmed_by_metric.values() {
                    if *m_new == 0 {
                        continue;
                    }
                    let changing_in_metric: Vec<String> = lmap
                        .iter()
                        .filter(|(_, sk)| sk.estimate() > 1)
                        .map(|(lname, _)| lname.clone())
                        .collect();
                    match changing_in_metric.len() {
                        0 => {}
                        1 => {
                            *confirmed_attr_by_label
                                .entry(changing_in_metric[0].clone())
                                .or_default() += *m_new;
                        }
                        _ => {
                            ambiguous_multi_label = true;
                            break;
                        }
                    }
                }
                if ambiguous_multi_label {
                    incomplete_reason = Some("baseline_unavailable");
                } else {
                    changing = confirmed_attr_by_label
                        .into_iter()
                        .filter_map(|(name, attributed)| {
                            let distinct = confirmed_label_distinct
                                .get(&name)
                                .map_or(0, ValueSketch::estimate);
                            (attributed > 0 && distinct > 1).then_some((name, distinct, attributed))
                        })
                        .collect();
                }
            }
        }
        changing.sort_by(|a, b| {
            b.2.cmp(&a.2)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| a.0.cmp(&b.0))
        });
        changing.truncate(3);

        // Cold-start / multi-row rejected batch preview (ONLY when confirmed state cannot identify
        // any confirmed changing label yet, e.g., confirmed=0 or a partial first batch with only
        // 1 confirmed series on a sibling shard): kept strictly separate from confirmed metrics and
        // NEVER given a fabricated churn percentage. Single-series rejections have d <= 1 so they
        // never leak any rejected label name here.
        let mut rejected_metrics: Vec<(String, u64)> = Vec::new();
        let mut rejected_labels: Vec<(String, u64)> = Vec::new();
        if (!has_confirmed_state
            || (changing.is_empty() && incomplete_reason.is_none() && effective_15m_total > 0))
            && !batch_packed_labels.is_empty()
        {
            let mut batch_m: BTreeMap<String, u64> = BTreeMap::new();
            let mut batch_l: BTreeMap<String, ValueSketch> = BTreeMap::new();
            for &packed in batch_packed_labels {
                let mut metric = UNKNOWN_METRIC;
                for (k, v) in PackedLabelsIter::new(packed) {
                    if k == "__name__" {
                        metric = v;
                    } else {
                        batch_l
                            .entry(k.to_owned())
                            .or_default()
                            .insert_bytes(v.as_bytes());
                    }
                }
                *batch_m.entry(metric.to_owned()).or_default() += 1;
            }
            if !has_confirmed_state {
                rejected_metrics = batch_m.into_iter().collect();
                rejected_metrics.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                rejected_metrics.truncate(3);
            }

            rejected_labels = batch_l
                .into_iter()
                .map(|(l, sk)| (l, sk.estimate()))
                .filter(|(_, d)| *d > 1)
                .collect();
            rejected_labels.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            rejected_labels.truncate(3);
        }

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
                hourwing_router::RateRecoveryReason::WaitingForClusterBudget => {
                    "waiting_for_cluster_budget"
                }
            };
            let shard_suffix = match shard_ctx {
                Some(ctx)
                    if ctx.shard_burst < ctx.cluster_burst
                        || ctx.shard_refill_per_hour < ctx.cluster_refill_per_hour =>
                {
                    format!(
                        " [shard_budget; cluster_burst={}, cluster_refill_per_hour={}]",
                        ctx.cluster_burst, ctx.cluster_refill_per_hour
                    )
                }
                _ => String::new(),
            };
            format!(
                "quota exceeded for {quota_desc} on {target_desc}: requested={} available={} burst={} refill_per_hour={} retry_after_ms={} ({reason_str}){shard_suffix}",
                est.requested, est.available, est.burst, est.refill_per_hour, retry_str
            )
        } else if let Some(ctx) = shard_ctx.filter(|ctx| ctx.shard_limit < ctx.cluster_limit) {
            format!(
                "quota exceeded for {quota_desc} on {target_desc}: observed {observed} > shard_limit {} (cluster_limit={})",
                ctx.shard_limit, ctx.cluster_limit
            )
        } else {
            format!(
                "quota exceeded for {quota_desc} on {target_desc}: observed {observed} > limit {limit}"
            )
        };

        // Explicitly declare local rejecting storage node scope, 15m window, and confirmed denominator.
        let node_tag = match local_node_id {
            Some(id) => format!("node-{id}"),
            None => "local".to_owned(),
        };
        if let Some(reason) = incomplete_reason {
            msg.push_str(&format!(
                "; attribution_scope=local_node({node_tag}, primary_tablets, window=15m, confirmed_15m={effective_15m_total}, incomplete={reason})"
            ));
        } else {
            msg.push_str(&format!(
                "; attribution_scope=local_node({node_tag}, primary_tablets, window=15m, confirmed_15m={effective_15m_total})"
            ));
        }

        if has_confirmed_state {
            if !top_metrics.is_empty() {
                let list: Vec<String> = top_metrics
                    .iter()
                    .map(|(m, c)| format!("{m}({c})"))
                    .collect();
                msg.push_str("; top_metrics=[");
                msg.push_str(&list.join(", "));
                msg.push(']');
            }
            if let Some(reason) = incomplete_reason {
                msg.push_str(&format!(
                    "; top_changing_labels=[] (attribution_incomplete={reason})"
                ));
            } else if !changing.is_empty() && effective_15m_total > 0 {
                let denom = effective_15m_total as f64;
                let list: Vec<String> = changing
                    .iter()
                    .map(|(l, d, attributed)| {
                        let pct = round2((*attributed as f64 / denom) * 100.0);
                        format!(
                            "{l}({d} vals, {attributed}/{effective_15m_total} = {pct:.2}% confirmed_15m)"
                        )
                    })
                    .collect();
                msg.push_str("; top_changing_labels=[");
                msg.push_str(&list.join(", "));
                msg.push(']');
                if recombination_15m > 0 {
                    msg.push_str(&format!("; recombination_15m={recombination_15m}"));
                }
                if confirmed_15m_overflow > 0 && exact_local.is_none() {
                    msg.push_str(&format!(
                        "; confirmed_15m_overflow={confirmed_15m_overflow}"
                    ));
                }
            } else if effective_15m_total == 0 {
                msg.push_str("; top_changing_labels=[] (confirmed_15m=0)");
            } else if recombination_15m > 0 {
                msg.push_str(&format!(
                    "; top_changing_labels=[] (recombination_15m={recombination_15m})"
                ));
            } else if !rejected_labels.is_empty() {
                let list: Vec<String> = rejected_labels
                    .iter()
                    .map(|(l, d)| format!("{l}({d} vals)"))
                    .collect();
                msg.push_str("; rejected_batch_changing_labels=[");
                msg.push_str(&list.join(", "));
                msg.push(']');
            }
        } else {
            msg.push_str("; top_metrics=[] (confirmed=0)");
            if !rejected_metrics.is_empty() {
                let list: Vec<String> = rejected_metrics
                    .iter()
                    .map(|(m, c)| format!("{m}({c})"))
                    .collect();
                msg.push_str("; rejected_batch_metrics=[");
                msg.push_str(&list.join(", "));
                msg.push(']');
            }
            if !rejected_labels.is_empty() {
                let list: Vec<String> = rejected_labels
                    .iter()
                    .map(|(l, d)| format!("{l}({d} vals)"))
                    .collect();
                msg.push_str("; rejected_batch_changing_labels=[");
                msg.push_str(&list.join(", "));
                msg.push(']');
            }
        }
        msg
    }

    /// Captures compact active-metric and 15m churn fallback counts for `scope` under lock
    /// so off-lock 429 formatting never needs to re-acquire `cardinality.write()`.
    pub(crate) fn capture_fallback_summary(
        &self,
        scope: ScopeId,
        wall_ms: i64,
    ) -> Local429FallbackSummary {
        let mut active_metrics: BTreeMap<String, u64> = BTreeMap::new();
        for schema in self.registry.schemas.values() {
            if schema.active_series > 0 && schema.scope == scope {
                *active_metrics.entry(schema.metric.to_string()).or_default() +=
                    schema.active_series;
            }
        }
        let mut fallback_15m_total: u64 = 0;
        let mut fallback_15m_metrics: BTreeMap<String, u64> = BTreeMap::new();
        let now_minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        let min_minute = now_minute.saturating_sub(14);
        for (_, bucket) in self.churn.buckets.range(min_minute..=now_minute) {
            if let Some(sb) = bucket.by_scope.get(&scope) {
                fallback_15m_total = fallback_15m_total.saturating_add(sb.new_series);
                for (m, mb) in &sb.named_metrics {
                    if mb.new_series > 0 {
                        *fallback_15m_metrics.entry(m.to_string()).or_default() += mb.new_series;
                    }
                }
            }
        }
        Local429FallbackSummary {
            active_metrics,
            fallback_15m_total,
            fallback_15m_metrics,
        }
    }
}

/// Lock-free formatter for off-lock 429 explanations using a pre-captured `Local429FallbackSummary`
/// and exact `LocalScope15mAttribution`. Produces byte-for-byte identical format to
/// `GovernanceState::explain_quota_exceeded_exact` without touching `cardinality` lock.
#[allow(clippy::too_many_arguments)]
pub(crate) fn format_local_429_message(
    route_key: &str,
    tenant_namespace: Option<&str>,
    dimension: QuotaDimension,
    limit: u64,
    observed: u64,
    limits: QuotaLimits,
    rate_estimate: Option<hourwing_router::CardinalityRateEstimate>,
    shard_ctx: Option<ShardQuotaExplanation>,
    batch_packed_labels: &[&[u8]],
    local_node_id: Option<u64>,
    fallback: &Local429FallbackSummary,
    exact_local: &LocalScope15mAttribution,
) -> String {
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

    let mut metric_counts = if dimension == QuotaDimension::ActiveSeries {
        fallback.active_metrics.clone()
    } else if !exact_local.metric_new_counts.is_empty() {
        exact_local.metric_new_counts.clone()
    } else {
        fallback.fallback_15m_metrics.clone()
    };
    let effective_15m_total =
        if exact_local.incomplete_reason.is_none() || exact_local.confirmed_15m_total > 0 {
            exact_local.confirmed_15m_total
        } else {
            fallback.fallback_15m_total
        };
    if metric_counts.is_empty() && !fallback.fallback_15m_metrics.is_empty() {
        metric_counts = fallback.fallback_15m_metrics.clone();
    }

    let has_confirmed_state = !metric_counts.is_empty() || effective_15m_total > 0;
    let mut top_metrics: Vec<(String, u64)> = metric_counts.into_iter().collect();
    top_metrics.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    top_metrics.truncate(3);

    let incomplete_reason = if has_confirmed_state {
        exact_local.incomplete_reason
    } else {
        None
    };
    let recombination_15m = if has_confirmed_state {
        exact_local.recombination
    } else {
        0
    };
    let mut changing: Vec<(String, u64, u64)> =
        if has_confirmed_state && incomplete_reason.is_none() {
            exact_local
                .by_label
                .iter()
                .filter_map(|(name, &(attributed, distinct))| {
                    (attributed > 0).then_some((name.clone(), distinct.max(1), attributed))
                })
                .collect()
        } else {
            Vec::new()
        };
    changing.sort_by(|a, b| {
        b.2.cmp(&a.2)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.0.cmp(&b.0))
    });
    changing.truncate(3);

    let mut rejected_metrics: Vec<(String, u64)> = Vec::new();
    let mut rejected_labels: Vec<(String, u64)> = Vec::new();
    if (!has_confirmed_state
        || (changing.is_empty() && incomplete_reason.is_none() && effective_15m_total > 0))
        && !batch_packed_labels.is_empty()
    {
        let mut batch_m: BTreeMap<String, u64> = BTreeMap::new();
        let mut batch_l: BTreeMap<String, ValueSketch> = BTreeMap::new();
        for &packed in batch_packed_labels {
            let mut metric = UNKNOWN_METRIC;
            for (k, v) in PackedLabelsIter::new(packed) {
                if k == "__name__" {
                    metric = v;
                } else {
                    batch_l
                        .entry(k.to_owned())
                        .or_default()
                        .insert_bytes(v.as_bytes());
                }
            }
            *batch_m.entry(metric.to_owned()).or_default() += 1;
        }
        if !has_confirmed_state {
            rejected_metrics = batch_m.into_iter().collect();
            rejected_metrics.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            rejected_metrics.truncate(3);
        }
        rejected_labels = batch_l
            .into_iter()
            .map(|(l, sk)| (l, sk.estimate()))
            .filter(|(_, d)| *d > 1)
            .collect();
        rejected_labels.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        rejected_labels.truncate(3);
    }

    let mut msg = if let Some(est) = rate_estimate {
        let retry_str = match est.retry_after_ms {
            Some(ms) => ms.to_string(),
            None => "null".to_owned(),
        };
        let reason_str = match est.reason {
            hourwing_router::RateRecoveryReason::Refillable => "refillable_no_concurrency_estimate",
            hourwing_router::RateRecoveryReason::ZeroRefillRate => "zero_refill_rate",
            hourwing_router::RateRecoveryReason::ExceedsBurstCapacity => "exceeds_burst_capacity",
            hourwing_router::RateRecoveryReason::PendingInFlight => "pending_inflight_reservations",
            hourwing_router::RateRecoveryReason::WaitingForClusterBudget => {
                "waiting_for_cluster_budget"
            }
        };
        let shard_suffix = match shard_ctx {
            Some(ctx)
                if ctx.shard_burst < ctx.cluster_burst
                    || ctx.shard_refill_per_hour < ctx.cluster_refill_per_hour =>
            {
                format!(
                    " [shard_budget; cluster_burst={}, cluster_refill_per_hour={}]",
                    ctx.cluster_burst, ctx.cluster_refill_per_hour
                )
            }
            _ => String::new(),
        };
        format!(
            "quota exceeded for {quota_desc} on {target_desc}: requested={} available={} burst={} refill_per_hour={} retry_after_ms={} ({reason_str}){shard_suffix}",
            est.requested, est.available, est.burst, est.refill_per_hour, retry_str
        )
    } else if let Some(ctx) = shard_ctx.filter(|ctx| ctx.shard_limit < ctx.cluster_limit) {
        format!(
            "quota exceeded for {quota_desc} on {target_desc}: observed {observed} > shard_limit {} (cluster_limit={})",
            ctx.shard_limit, ctx.cluster_limit
        )
    } else {
        format!(
            "quota exceeded for {quota_desc} on {target_desc}: observed {observed} > limit {limit}"
        )
    };

    let node_tag = match local_node_id {
        Some(id) => format!("node-{id}"),
        None => "local".to_owned(),
    };
    if let Some(reason) = incomplete_reason {
        msg.push_str(&format!(
            "; attribution_scope=local_node({node_tag}, primary_tablets, window=15m, confirmed_15m={effective_15m_total}, incomplete={reason})"
        ));
    } else {
        msg.push_str(&format!(
            "; attribution_scope=local_node({node_tag}, primary_tablets, window=15m, confirmed_15m={effective_15m_total})"
        ));
    }

    if has_confirmed_state {
        if !top_metrics.is_empty() {
            let list: Vec<String> = top_metrics
                .iter()
                .map(|(m, c)| format!("{m}({c})"))
                .collect();
            msg.push_str("; top_metrics=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
        }
        if let Some(reason) = incomplete_reason {
            msg.push_str(&format!(
                "; top_changing_labels=[] (attribution_incomplete={reason})"
            ));
        } else if !changing.is_empty() && effective_15m_total > 0 {
            let denom = effective_15m_total as f64;
            let list: Vec<String> = changing
                .iter()
                .map(|(l, d, attributed)| {
                    let pct = round2((*attributed as f64 / denom) * 100.0);
                    format!(
                        "{l}({d} vals, {attributed}/{effective_15m_total} = {pct:.2}% confirmed_15m)"
                    )
                })
                .collect();
            msg.push_str("; top_changing_labels=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
            if recombination_15m > 0 {
                msg.push_str(&format!("; recombination_15m={recombination_15m}"));
            }
        } else if effective_15m_total == 0 {
            msg.push_str("; top_changing_labels=[] (confirmed_15m=0)");
        } else if recombination_15m > 0 {
            msg.push_str(&format!(
                "; top_changing_labels=[] (recombination_15m={recombination_15m})"
            ));
        } else if !rejected_labels.is_empty() {
            let list: Vec<String> = rejected_labels
                .iter()
                .map(|(l, d)| format!("{l}({d} vals)"))
                .collect();
            msg.push_str("; rejected_batch_changing_labels=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
        }
    } else {
        msg.push_str("; top_metrics=[] (confirmed=0)");
        if !rejected_metrics.is_empty() {
            let list: Vec<String> = rejected_metrics
                .iter()
                .map(|(m, c)| format!("{m}({c})"))
                .collect();
            msg.push_str("; rejected_batch_metrics=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
        }
        if !rejected_labels.is_empty() {
            let list: Vec<String> = rejected_labels
                .iter()
                .map(|(l, d)| format!("{l}({d} vals)"))
                .collect();
            msg.push_str("; rejected_batch_changing_labels=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
        }
    }
    msg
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
    #[serde(default)]
    pub overflow_new_series: u64,
    pub metrics: Vec<MetricChurnSnapshot>,
    pub labels: Vec<LabelChurnSnapshot>,
}

pub(crate) const GOVERNANCE_RPC_PROTOCOL_V2: u16 = 2;
pub(crate) const GOVERNANCE_RPC_MAX_REQUEST_BYTES: usize = 64 * 1024;
pub(crate) const GOVERNANCE_RPC_TARGET_PAGE_BYTES: usize = 1024 * 1024;
pub(crate) const GOVERNANCE_RPC_HARD_MAX_BYTES: usize = 8 * 1024 * 1024;
const GOVERNANCE_RPC_SAFETY_MARGIN_BYTES: usize = 64 * 1024;
const GOVERNANCE_SNAPSHOT_CACHE_MAX_ENTRIES: usize = 4;
const GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const GOVERNANCE_SNAPSHOT_TTL_MS: i64 = 10_000;

const COMPACT_BASELINE_EXACT_CAP: usize = 512;
const COMPACT_BASELINE_MERGED_EXACT_CAP: usize = 1024;
const COMPACT_BLOOM_DEFAULT_BITS: u32 = 131_072; // 16 KiB raw (~21.8 KiB base64)
const COMPACT_BLOOM_MIN_BITS: u32 = 4096;
const COMPACT_BLOOM_K: u8 = 7;
pub(crate) const COMPACT_REFINE_BATCH_BUDGET_BYTES: usize = 48 * 1024;

#[inline]
fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

#[inline]
fn is_false(v: &bool) -> bool {
    !*v
}

const B64_ENC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut chunks = input.chunks_exact(3);
    for c in &mut chunks {
        let n = (u32::from(c[0]) << 16) | (u32::from(c[1]) << 8) | u32::from(c[2]);
        out.push(B64_ENC[((n >> 18) & 63) as usize] as char);
        out.push(B64_ENC[((n >> 12) & 63) as usize] as char);
        out.push(B64_ENC[((n >> 6) & 63) as usize] as char);
        out.push(B64_ENC[(n & 63) as usize] as char);
    }
    match chunks.remainder() {
        [a] => {
            let n = u32::from(*a) << 16;
            out.push(B64_ENC[((n >> 18) & 63) as usize] as char);
            out.push(B64_ENC[((n >> 12) & 63) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [a, b] => {
            let n = (u32::from(*a) << 16) | (u32::from(*b) << 8);
            out.push(B64_ENC[((n >> 18) & 63) as usize] as char);
            out.push(B64_ENC[((n >> 12) & 63) as usize] as char);
            out.push(B64_ENC[((n >> 6) & 63) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
    out
}

fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    if bytes.len() % 4 != 0 {
        return None;
    }
    let val = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for chunk in bytes.chunks_exact(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if chunk[2] == b'=' {
            if chunk[3] != b'=' {
                return None;
            }
            out.push((a << 2) | (b >> 4));
        } else if chunk[3] == b'=' {
            let c = val(chunk[2])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
            out.push((c << 6) | d);
        }
    }
    Some(out)
}

/// Base64-compact wire encoding for [`ValueSketch`] (256 B HLL -> 344 B JSON string instead of ~750 B array).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "k", content = "v")]
pub(crate) enum CompactValueSketch {
    #[serde(rename = "e")]
    Exact(Vec<u64>),
    #[serde(rename = "h")]
    Hll(String),
}

impl Default for CompactValueSketch {
    fn default() -> Self {
        Self::Exact(Vec::new())
    }
}

impl From<&ValueSketch> for CompactValueSketch {
    fn from(sk: &ValueSketch) -> Self {
        match sk {
            ValueSketch::Exact(hashes) => Self::Exact(hashes.clone()),
            ValueSketch::Hll(regs) => Self::Hll(base64_encode(regs)),
        }
    }
}

impl CompactValueSketch {
    pub(crate) fn to_value_sketch(&self) -> ValueSketch {
        match self {
            Self::Exact(hashes) => ValueSketch::Exact(hashes.clone()),
            Self::Hll(b64) => match base64_decode(b64) {
                Some(regs) if regs.len() == HLL_REGISTERS => ValueSketch::Hll(regs),
                _ => ValueSketch::default(),
            },
        }
    }
}

#[inline]
fn bloom_insert(bitset: &mut [u8], bits: u32, k: u8, h: u64) {
    let mask = (bits as usize) - 1;
    let h2 = h.rotate_right(32).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    for i in 0..k {
        let idx = (h.wrapping_add(u64::from(i).wrapping_mul(h2)) as usize) & mask;
        bitset[idx >> 3] |= 1u8 << (idx & 7);
    }
}

#[inline]
fn bloom_contains(bitset: &[u8], bits: u32, k: u8, h: u64) -> bool {
    if bits == 0 || !bits.is_power_of_two() || bitset.len() != (bits as usize) / 8 {
        return false;
    }
    let mask = (bits as usize) - 1;
    let h2 = h.rotate_right(32).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    for i in 0..k {
        let idx = (h.wrapping_add(u64::from(i).wrapping_mul(h2)) as usize) & mask;
        if (bitset[idx >> 3] & (1u8 << (idx & 7))) == 0 {
            return false;
        }
    }
    true
}

fn fold_bloom_bitset(src: &[u8], src_bits: u32, dst_bits: u32) -> Vec<u8> {
    if src_bits <= dst_bits || !dst_bits.is_power_of_two() {
        return src.to_vec();
    }
    let dst_bytes = (dst_bits as usize) / 8;
    let mut dst = vec![0u8; dst_bytes];
    for (i, &byte) in src.iter().enumerate() {
        dst[i & (dst_bytes - 1)] |= byte;
    }
    dst
}

/// Compact wire filter representing a label's baseline value set on a storage node or cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "k", content = "v")]
pub(crate) enum CompactBaselineFilter {
    /// Base64-encoded sorted little-endian `u64` hashes (exact, zero false positives).
    #[serde(rename = "h")]
    ExactHashes(String),
    /// Compact power-of-two Bloom filter (zero false negatives; bitwise-OR mergeable across nodes).
    #[serde(rename = "b")]
    Bloom { k: u8, bits: u32, data: String },
}

#[derive(Clone, Debug)]
enum CompactBaselineFilterBuilder {
    Exact(BTreeSet<u64>),
    Bloom { k: u8, bits: u32, bitset: Vec<u8> },
}

impl CompactBaselineFilterBuilder {
    fn from_hash_set(hashes: &hashbrown::HashSet<u64>, exact_cap: usize, bloom_bits: u32) -> Self {
        if hashes.len() <= exact_cap {
            Self::Exact(hashes.iter().copied().collect())
        } else {
            let bits = bloom_bits.max(COMPACT_BLOOM_MIN_BITS);
            let mut bitset = vec![0u8; (bits as usize) / 8];
            for &h in hashes {
                bloom_insert(&mut bitset, bits, COMPACT_BLOOM_K, h);
            }
            Self::Bloom {
                k: COMPACT_BLOOM_K,
                bits,
                bitset,
            }
        }
    }

    fn from_wire(wire: &CompactBaselineFilter) -> Option<Self> {
        match wire {
            CompactBaselineFilter::ExactHashes(b64) => {
                let raw = base64_decode(b64)?;
                if raw.len() % 8 != 0 {
                    return None;
                }
                let mut set = BTreeSet::new();
                for chunk in raw.chunks_exact(8) {
                    set.insert(u64::from_le_bytes(chunk.try_into().ok()?));
                }
                Some(Self::Exact(set))
            }
            CompactBaselineFilter::Bloom { k, bits, data } => {
                if *bits == 0 || !bits.is_power_of_two() || *k == 0 {
                    return None;
                }
                let bitset = base64_decode(data)?;
                if bitset.len() != (*bits as usize) / 8 {
                    return None;
                }
                Some(Self::Bloom {
                    k: *k,
                    bits: *bits,
                    bitset,
                })
            }
        }
    }

    fn to_wire(&self) -> CompactBaselineFilter {
        match self {
            Self::Exact(set) => {
                let mut raw = Vec::with_capacity(set.len() * 8);
                for &h in set {
                    raw.extend_from_slice(&h.to_le_bytes());
                }
                CompactBaselineFilter::ExactHashes(base64_encode(&raw))
            }
            Self::Bloom { k, bits, bitset } => CompactBaselineFilter::Bloom {
                k: *k,
                bits: *bits,
                data: base64_encode(bitset),
            },
        }
    }

    fn fold_bloom_to(&mut self, max_bits: u32) {
        if let Self::Bloom { bits, bitset, .. } = self {
            if *bits > max_bits && max_bits.is_power_of_two() {
                *bitset = fold_bloom_bitset(bitset, *bits, max_bits);
                *bits = max_bits;
            }
        }
    }

    fn upgrade_to_bloom(&mut self, target_bits: u32, target_k: u8) {
        if let Self::Exact(set) = self {
            let bits = target_bits.max(COMPACT_BLOOM_MIN_BITS);
            let mut bitset = vec![0u8; (bits as usize) / 8];
            for &h in set.iter() {
                bloom_insert(&mut bitset, bits, target_k, h);
            }
            *self = Self::Bloom {
                k: target_k,
                bits,
                bitset,
            };
        }
    }

    fn merge(&mut self, other: &Self, exact_cap: usize) {
        match other {
            Self::Exact(other_set) => match self {
                Self::Exact(my_set) => {
                    my_set.extend(other_set.iter().copied());
                    if my_set.len() > exact_cap {
                        self.upgrade_to_bloom(COMPACT_BLOOM_DEFAULT_BITS, COMPACT_BLOOM_K);
                    }
                }
                Self::Bloom { k, bits, bitset } => {
                    for &h in other_set {
                        bloom_insert(bitset, *bits, *k, h);
                    }
                }
            },
            Self::Bloom {
                k: ok,
                bits: obits,
                bitset: obitset,
            } => {
                if matches!(self, Self::Exact(_)) {
                    self.upgrade_to_bloom(*obits, *ok);
                }
                if let Self::Bloom { bits, bitset, .. } = self {
                    let common_bits = (*bits).min(*obits);
                    if *bits > common_bits {
                        *bitset = fold_bloom_bitset(bitset, *bits, common_bits);
                        *bits = common_bits;
                    }
                    if *obits > common_bits {
                        let folded = fold_bloom_bitset(obitset, *obits, common_bits);
                        for (dst, &src) in bitset.iter_mut().zip(folded.iter()) {
                            *dst |= src;
                        }
                    } else {
                        for (dst, &src) in bitset.iter_mut().zip(obitset.iter()) {
                            *dst |= src;
                        }
                    }
                }
            }
        }
    }

    #[inline]
    fn contains_hash(&self, h: u64) -> bool {
        match self {
            Self::Exact(set) => set.contains(&h),
            Self::Bloom { k, bits, bitset } => bloom_contains(bitset, *bits, *k, h),
        }
    }

    fn is_exact_subset_of(&self, superset: &Self) -> bool {
        match (self, superset) {
            (Self::Exact(a), Self::Exact(b)) => a.is_subset(b),
            _ => false,
        }
    }
}

/// Compact per-label summary within one `(scope_id, metric)` on one storage node.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompactLabelSummary {
    pub label: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub baseline_series_with_label: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_filter: Option<CompactBaselineFilter>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_values: Option<CompactValueSketch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_new_values: Option<CompactValueSketch>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub local_absent_changed: bool,
}

/// Compact per-`(scope_id, metric)` attribution summary for one storage node.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompactMetricAttributionEntry {
    pub scope_id: u32,
    pub metric: String,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub baseline_series_count: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub created_series_count: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<CompactLabelSummary>,
    /// Aggregated `(sorted_label_indices, count)` combos relative to local (or refined global) baseline.
    /// Empty index vec `[]` records recombination count.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_combo_counts: Vec<(Vec<u16>, u64)>,
}

/// One label's merged global baseline filter passed in a Round-2 cross-primary refinement query.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompactLabelBaselineRef {
    pub label: String,
    pub filter: CompactBaselineFilter,
}

/// Round-2 refinement request for one `(scope_id, metric)` whose global baseline spans multiple primaries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompactMetricRefineQuery {
    pub scope_id: u32,
    pub metric: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub global_mandatory_labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub baseline_filters: Vec<CompactLabelBaselineRef>,
}

/// Round-2 refined exact attribution combos for one `(scope_id, metric)` on one storage node.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompactMetricRefineResult {
    pub scope_id: u32,
    pub metric: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub combo_counts: Vec<(Vec<u16>, u64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_values: Vec<Option<CompactValueSketch>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub absent_changed: Vec<u16>,
}

/// Zero-allocation streaming scan helper that visits one series' labels into reusable buffers.
fn visit_series_into_scratch(
    dir: &ReplicaSeriesDirectory,
    sid: SeriesId,
    buf: &mut Vec<u8>,
    spans: &mut Vec<(usize, usize, usize, usize)>,
) -> Option<Option<(usize, usize)>> {
    buf.clear();
    spans.clear();
    let mut metric_span: Option<(usize, usize)> = None;
    let found = dir.visit_labels(sid, |k, v| {
        if k == "__name__" {
            let s = buf.len();
            buf.extend_from_slice(v.as_bytes());
            metric_span = Some((s, buf.len()));
        } else {
            let ks = buf.len();
            buf.extend_from_slice(k.as_bytes());
            let ke = buf.len();
            let vs = buf.len();
            buf.extend_from_slice(v.as_bytes());
            let ve = buf.len();
            spans.push((ks, ke, vs, ve));
        }
        true
    });
    if !found {
        return None;
    }
    Some(metric_span)
}

#[derive(Default)]
struct StreamingMetricState {
    label_names: Vec<String>,
    label_ids: FastHashMap<Box<str>, u16>,
    baseline_series_count: u64,
    baseline_series_with_label: Vec<u64>,
    baseline_hashes: Vec<hashbrown::HashSet<u64>>,
    created_series_count: u64,
    created_values: Vec<ValueSketch>,
    local_new_values: Vec<Option<ValueSketch>>,
    local_absent_changed: Vec<bool>,
    local_combo_counts: BTreeMap<Vec<u16>, u64>,
}

impl StreamingMetricState {
    #[inline]
    fn intern_label(&mut self, name: &str) -> u16 {
        if let Some(&id) = self.label_ids.get(name) {
            return id;
        }
        let id = u16::try_from(self.label_names.len()).unwrap_or(u16::MAX);
        let owned: Box<str> = name.into();
        self.label_ids.insert(owned, id);
        self.label_names.push(name.to_owned());
        self.baseline_series_with_label.push(0);
        self.baseline_hashes.push(hashbrown::HashSet::new());
        self.created_values.push(ValueSketch::default());
        self.local_new_values.push(None);
        self.local_absent_changed.push(false);
        id
    }

    fn into_compact_entry(self, scope_id: u32, metric: String) -> CompactMetricAttributionEntry {
        let n_labels = self.label_names.len();
        let mut order: Vec<usize> = (0..n_labels).collect();
        order.sort_by(|&a, &b| self.label_names[a].cmp(&self.label_names[b]));
        let mut old_to_new = vec![0u16; n_labels];
        for (new_idx, &old_idx) in order.iter().enumerate() {
            old_to_new[old_idx] = new_idx as u16;
        }

        // Count how many labels exceed exact hash cap so one metric's Bloom filters stay bounded.
        let large_labels = self
            .baseline_hashes
            .iter()
            .filter(|set| set.len() > COMPACT_BASELINE_EXACT_CAP)
            .count();
        let bloom_bits = if large_labels <= 2 {
            COMPACT_BLOOM_DEFAULT_BITS
        } else {
            let div = large_labels.next_power_of_two() as u32;
            (COMPACT_BLOOM_DEFAULT_BITS / (div / 2).max(1)).max(COMPACT_BLOOM_MIN_BITS)
        };

        let mut labels = Vec::with_capacity(n_labels);
        for &old_idx in &order {
            let b_cnt = self.baseline_series_with_label[old_idx];
            let baseline_filter = if b_cnt > 0 && !self.baseline_hashes[old_idx].is_empty() {
                Some(
                    CompactBaselineFilterBuilder::from_hash_set(
                        &self.baseline_hashes[old_idx],
                        COMPACT_BASELINE_EXACT_CAP,
                        bloom_bits,
                    )
                    .to_wire(),
                )
            } else {
                None
            };
            let created_values = if self.created_series_count > 0 {
                let sk = &self.created_values[old_idx];
                if sk.estimate() > 0 {
                    Some(CompactValueSketch::from(sk))
                } else {
                    None
                }
            } else {
                None
            };
            let local_new_values = self.local_new_values[old_idx]
                .as_ref()
                .map(CompactValueSketch::from);
            labels.push(CompactLabelSummary {
                label: self.label_names[old_idx].clone(),
                baseline_series_with_label: b_cnt,
                baseline_filter,
                created_values,
                local_new_values,
                local_absent_changed: self.local_absent_changed[old_idx],
            });
        }

        let mut remapped_combos: BTreeMap<Vec<u16>, u64> = BTreeMap::new();
        for (combo, count) in self.local_combo_counts {
            let mut mapped: Vec<u16> = combo
                .into_iter()
                .map(|old| old_to_new[old as usize])
                .collect();
            mapped.sort_unstable();
            mapped.dedup();
            *remapped_combos.entry(mapped).or_default() += count;
        }

        CompactMetricAttributionEntry {
            scope_id,
            metric,
            baseline_series_count: self.baseline_series_count,
            created_series_count: self.created_series_count,
            labels,
            local_combo_counts: remapped_combos.into_iter().collect(),
        }
    }
}

/// Builds compact per-metric attribution entries for one scope via zero-`SeriesLabelTuple`-allocation
/// streaming over `ReplicaSeriesDirectory`. Returns `(entries, missing_dir_or_series)`.
pub(crate) fn build_compact_metrics_for_scope_streaming(
    scope: ScopeId,
    blocks: &ScopeWindowBlocks,
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<(Vec<CompactMetricAttributionEntry>, bool), String> {
    let mut metrics: FastHashMap<Box<str>, StreamingMetricState> = FastHashMap::new();
    let mut scratch_buf: Vec<u8> = Vec::with_capacity(512);
    let mut scratch_spans: Vec<(usize, usize, usize, usize)> = Vec::with_capacity(32);
    let mut missing = false;
    let mut step = 0usize;

    // Pass 1: baseline_blocks (skipped entirely when empty).
    for (tid, sid) in iter_block_ids(&blocks.baseline_blocks) {
        if step & 0xff == 0 && should_abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        step += 1;
        let Some(dir) = dirs.get(&tid) else {
            missing = true;
            continue;
        };
        let Some(metric_span) =
            visit_series_into_scratch(dir, sid, &mut scratch_buf, &mut scratch_spans)
        else {
            missing = true;
            continue;
        };
        let metric_str = match metric_span {
            Some((s, e)) => std::str::from_utf8(&scratch_buf[s..e]).unwrap_or(UNKNOWN_METRIC),
            None => UNKNOWN_METRIC,
        };
        let state = if let Some(existing) = metrics.get_mut(metric_str) {
            existing
        } else {
            metrics
                .entry(metric_str.into())
                .or_insert_with(StreamingMetricState::default)
        };
        state.baseline_series_count = state.baseline_series_count.saturating_add(1);
        for &(ks, ke, vs, ve) in &scratch_spans {
            if let Ok(k) = std::str::from_utf8(&scratch_buf[ks..ke]) {
                let lid = state.intern_label(k) as usize;
                state.baseline_series_with_label[lid] =
                    state.baseline_series_with_label[lid].saturating_add(1);
                let h = deterministic_hash64(&scratch_buf[vs..ve]);
                state.baseline_hashes[lid].insert(h);
            }
        }
    }

    // Precompute locally mandatory label indices per metric that has baseline > 0.
    let mut mandatory_by_metric: FastHashMap<Box<str>, Vec<u16>> = FastHashMap::new();
    for (mname, st) in &metrics {
        if st.baseline_series_count > 0 {
            let req: Vec<u16> = st
                .baseline_series_with_label
                .iter()
                .enumerate()
                .filter_map(|(idx, &cnt)| (cnt == st.baseline_series_count).then_some(idx as u16))
                .collect();
            if !req.is_empty() {
                mandatory_by_metric.insert(mname.clone(), req);
            }
        }
    }

    // Pass 2: created_blocks (zero per-series heap allocations).
    let mut changed_buf: Vec<u16> = Vec::with_capacity(16);
    let mut seen_lids: Vec<u16> = Vec::with_capacity(32);
    for (tid, sid) in iter_block_ids(&blocks.created_blocks) {
        if step & 0xff == 0 && should_abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        step += 1;
        let Some(dir) = dirs.get(&tid) else {
            missing = true;
            continue;
        };
        let Some(metric_span) =
            visit_series_into_scratch(dir, sid, &mut scratch_buf, &mut scratch_spans)
        else {
            missing = true;
            continue;
        };
        let metric_str = match metric_span {
            Some((s, e)) => std::str::from_utf8(&scratch_buf[s..e]).unwrap_or(UNKNOWN_METRIC),
            None => UNKNOWN_METRIC,
        };
        let state = if let Some(existing) = metrics.get_mut(metric_str) {
            existing
        } else {
            metrics
                .entry(metric_str.into())
                .or_insert_with(StreamingMetricState::default)
        };
        state.created_series_count = state.created_series_count.saturating_add(1);
        let has_local_baseline = state.baseline_series_count > 0;
        changed_buf.clear();
        seen_lids.clear();

        for &(ks, ke, vs, ve) in &scratch_spans {
            if let Ok(k) = std::str::from_utf8(&scratch_buf[ks..ke]) {
                let lid = state.intern_label(k);
                let idx = lid as usize;
                let h = deterministic_hash64(&scratch_buf[vs..ve]);
                state.created_values[idx].insert_hash(h);
                if has_local_baseline {
                    seen_lids.push(lid);
                    if !state.baseline_hashes[idx].contains(&h) {
                        changed_buf.push(lid);
                        state.local_new_values[idx]
                            .get_or_insert_with(ValueSketch::default)
                            .insert_hash(h);
                    }
                }
            }
        }
        if has_local_baseline {
            if let Some(req) = mandatory_by_metric.get(metric_str) {
                for &req_lid in req {
                    if !seen_lids.contains(&req_lid) {
                        changed_buf.push(req_lid);
                        state.local_absent_changed[req_lid as usize] = true;
                    }
                }
            }
            changed_buf.sort_unstable();
            changed_buf.dedup();
            if let Some(cnt) = state.local_combo_counts.get_mut(&changed_buf) {
                *cnt = cnt.saturating_add(1);
            } else {
                state.local_combo_counts.insert(changed_buf.clone(), 1);
            }
        }
    }

    let mut out: Vec<CompactMetricAttributionEntry> = metrics
        .into_iter()
        .map(|(m, st)| st.into_compact_entry(scope.0, m.into_string()))
        .collect();
    out.sort_by(|a, b| a.metric.cmp(&b.metric));
    Ok((out, missing))
}

/// Round-2 cross-primary refinement over cached `ScopeWindowBlocks` + `ReplicaSeriesDirectory`.
/// Evaluates each requested `(scope_id, metric)` against the cluster-merged baseline filters
/// and global mandatory labels without touching `cardinality` lock.
pub(crate) fn refine_compact_metrics_from_blocks(
    scope_blocks: &BTreeMap<ScopeId, ScopeWindowBlocks>,
    dirs: &BTreeMap<TabletId, Arc<ReplicaSeriesDirectory>>,
    queries: &[CompactMetricRefineQuery],
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<Vec<CompactMetricRefineResult>, String> {
    struct RefineState {
        scope_id: u32,
        metric: String,
        label_names: Vec<String>,
        label_ids: FastHashMap<Box<str>, u16>,
        filters: Vec<Option<CompactBaselineFilterBuilder>>,
        mandatory: Vec<u16>,
        combo_counts: BTreeMap<Vec<u16>, u64>,
        new_values: Vec<Option<ValueSketch>>,
        absent_changed: Vec<bool>,
    }

    impl RefineState {
        fn new(q: &CompactMetricRefineQuery) -> Result<Self, String> {
            let mut label_names: Vec<String> = Vec::new();
            let mut label_ids: FastHashMap<Box<str>, u16> = FastHashMap::new();
            let mut filters: Vec<Option<CompactBaselineFilterBuilder>> = Vec::new();
            let mut add = |name: &str| -> u16 {
                if let Some(&id) = label_ids.get(name) {
                    return id;
                }
                let id = label_names.len() as u16;
                label_ids.insert(name.into(), id);
                label_names.push(name.to_owned());
                id
            };
            let mut parsed_filters = Vec::with_capacity(q.baseline_filters.len());
            for r in &q.baseline_filters {
                let id = add(&r.label) as usize;
                let parsed = CompactBaselineFilterBuilder::from_wire(&r.filter)
                    .ok_or_else(|| "invalid compact baseline filter".to_owned())?;
                parsed_filters.push((id, parsed));
            }
            let mut mandatory = Vec::with_capacity(q.global_mandatory_labels.len());
            for m in &q.global_mandatory_labels {
                mandatory.push(add(m));
            }
            filters.resize_with(label_names.len(), || None);
            for (id, parsed) in parsed_filters {
                filters[id] = Some(parsed);
            }
            mandatory.sort_unstable();
            mandatory.dedup();
            let n = label_names.len();
            Ok(Self {
                scope_id: q.scope_id,
                metric: q.metric.clone(),
                label_names,
                label_ids,
                filters,
                mandatory,
                combo_counts: BTreeMap::new(),
                new_values: vec![None; n],
                absent_changed: vec![false; n],
            })
        }

        fn intern(&mut self, name: &str) -> u16 {
            if let Some(&id) = self.label_ids.get(name) {
                return id;
            }
            let id = self.label_names.len() as u16;
            self.label_ids.insert(name.into(), id);
            self.label_names.push(name.to_owned());
            self.filters.push(None);
            self.new_values.push(None);
            self.absent_changed.push(false);
            id
        }

        fn into_result(self) -> CompactMetricRefineResult {
            let new_values = self
                .new_values
                .iter()
                .map(|opt| opt.as_ref().map(CompactValueSketch::from))
                .collect();
            let absent_changed = self
                .absent_changed
                .iter()
                .enumerate()
                .filter_map(|(i, &b)| b.then_some(i as u16))
                .collect();
            CompactMetricRefineResult {
                scope_id: self.scope_id,
                metric: self.metric,
                labels: self.label_names,
                combo_counts: self.combo_counts.into_iter().collect(),
                new_values,
                absent_changed,
            }
        }
    }

    // Group queries by scope so we scan each scope's created_blocks at most once.
    let mut by_scope: BTreeMap<ScopeId, FastHashMap<Box<str>, RefineState>> = BTreeMap::new();
    for q in queries {
        let st = RefineState::new(q)?;
        by_scope
            .entry(ScopeId(q.scope_id))
            .or_default()
            .insert(q.metric.as_str().into(), st);
    }

    let mut scratch_buf: Vec<u8> = Vec::with_capacity(512);
    let mut scratch_spans: Vec<(usize, usize, usize, usize)> = Vec::with_capacity(32);
    let mut changed_buf: Vec<u16> = Vec::with_capacity(16);
    let mut seen_lids: Vec<u16> = Vec::with_capacity(32);
    let mut step = 0usize;

    for (scope, metric_states) in &mut by_scope {
        let Some(blocks) = scope_blocks.get(scope) else {
            continue;
        };
        for (tid, sid) in iter_block_ids(&blocks.created_blocks) {
            if step & 0xff == 0 && should_abort() {
                return Err("peer RPC deadline exceeded".to_owned());
            }
            step += 1;
            let Some(dir) = dirs.get(&tid) else {
                return Err("missing directory during compact refinement".to_owned());
            };
            let Some(metric_span) =
                visit_series_into_scratch(dir, sid, &mut scratch_buf, &mut scratch_spans)
            else {
                return Err("missing series during compact refinement".to_owned());
            };
            let metric_str = match metric_span {
                Some((s, e)) => std::str::from_utf8(&scratch_buf[s..e]).unwrap_or(UNKNOWN_METRIC),
                None => UNKNOWN_METRIC,
            };
            let Some(st) = metric_states.get_mut(metric_str) else {
                continue;
            };
            changed_buf.clear();
            seen_lids.clear();
            for &(ks, ke, vs, ve) in &scratch_spans {
                if let Ok(k) = std::str::from_utf8(&scratch_buf[ks..ke]) {
                    let lid = st.intern(k);
                    let idx = lid as usize;
                    seen_lids.push(lid);
                    let h = deterministic_hash64(&scratch_buf[vs..ve]);
                    let in_base = st.filters[idx].as_ref().is_some_and(|f| f.contains_hash(h));
                    if !in_base {
                        changed_buf.push(lid);
                        st.new_values[idx]
                            .get_or_insert_with(ValueSketch::default)
                            .insert_hash(h);
                    }
                }
            }
            for &req_lid in &st.mandatory {
                if !seen_lids.contains(&req_lid) {
                    changed_buf.push(req_lid);
                    st.absent_changed[req_lid as usize] = true;
                }
            }
            changed_buf.sort_unstable();
            changed_buf.dedup();
            if let Some(cnt) = st.combo_counts.get_mut(&changed_buf) {
                *cnt = cnt.saturating_add(1);
            } else {
                st.combo_counts.insert(changed_buf.clone(), 1);
            }
        }
    }

    let mut out = Vec::with_capacity(queries.len());
    for (_, metric_states) in by_scope {
        for (_, st) in metric_states {
            out.push(st.into_result());
        }
    }
    out.sort_by(|a, b| {
        a.scope_id
            .cmp(&b.scope_id)
            .then_with(|| a.metric.cmp(&b.metric))
    });
    Ok(out)
}

/// Converts a legacy v2 peer's `exact_baseline_page` + `exact_created_page` into compact entries
/// for seamless mixed-version aggregation alongside compact peers.
pub(crate) fn compact_entries_from_legacy_snapshot(
    snap: &NodeGovernanceSnapshot,
) -> Vec<CompactMetricAttributionEntry> {
    let mut states: BTreeMap<(u32, String), StreamingMetricState> = BTreeMap::new();
    if let Some(entries) = &snap.exact_baseline_page {
        for entry in entries {
            let st = states
                .entry((entry.scope_id, entry.metric.clone()))
                .or_default();
            st.baseline_series_count = st
                .baseline_series_count
                .saturating_add(entry.summary.baseline_series_count);
            for (lname, lv) in &entry.summary.label_values {
                let lid = st.intern_label(lname) as usize;
                st.baseline_series_with_label[lid] =
                    st.baseline_series_with_label[lid].saturating_add(lv.series_with_label);
                for v in &lv.values {
                    st.baseline_hashes[lid].insert(deterministic_hash64(v));
                }
            }
        }
    }
    if let Some(tuples) = &snap.exact_created_page {
        let mut mandatory_cache: BTreeMap<(u32, String), Vec<u16>> = BTreeMap::new();
        for (key, st) in &states {
            if st.baseline_series_count > 0 {
                let req: Vec<u16> = st
                    .baseline_series_with_label
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &c)| (c == st.baseline_series_count).then_some(i as u16))
                    .collect();
                mandatory_cache.insert(key.clone(), req);
            }
        }
        let mut changed = Vec::new();
        let mut seen = Vec::new();
        for tuple in tuples {
            let key = (tuple.scope_id, tuple.metric.clone());
            let st = states.entry(key.clone()).or_default();
            st.created_series_count = st.created_series_count.saturating_add(1);
            let has_base = st.baseline_series_count > 0;
            changed.clear();
            seen.clear();
            for (k, v) in &tuple.labels {
                let lid = st.intern_label(k);
                let idx = lid as usize;
                let h = deterministic_hash64(v);
                st.created_values[idx].insert_hash(h);
                if has_base {
                    seen.push(lid);
                    if !st.baseline_hashes[idx].contains(&h) {
                        changed.push(lid);
                        st.local_new_values[idx]
                            .get_or_insert_with(ValueSketch::default)
                            .insert_hash(h);
                    }
                }
            }
            if has_base {
                if let Some(req) = mandatory_cache.get(&key) {
                    for &req_lid in req {
                        if !seen.contains(&req_lid) {
                            changed.push(req_lid);
                            st.local_absent_changed[req_lid as usize] = true;
                        }
                    }
                }
                changed.sort_unstable();
                changed.dedup();
                *st.local_combo_counts.entry(changed.clone()).or_default() += 1;
            }
        }
    }
    states
        .into_iter()
        .map(|((scope_id, metric), st)| st.into_compact_entry(scope_id, metric))
        .collect()
}

/// Evaluates Round-2 refinement in-memory for a legacy v2 peer whose raw `exact_created_page`
/// tuples were already received on the coordinator (mixed-version cluster support).
pub(crate) fn refine_legacy_tuples_with_queries(
    tuples: &[SeriesLabelTuple],
    queries: &[CompactMetricRefineQuery],
) -> Result<Vec<CompactMetricRefineResult>, String> {
    let mut out = Vec::with_capacity(queries.len());
    for q in queries {
        let mut label_names: Vec<String> = Vec::new();
        let mut label_ids: FastHashMap<Box<str>, u16> = FastHashMap::new();
        let mut filters: Vec<Option<CompactBaselineFilterBuilder>> = Vec::new();
        let mut add = |name: &str| -> u16 {
            if let Some(&id) = label_ids.get(name) {
                return id;
            }
            let id = label_names.len() as u16;
            label_ids.insert(name.into(), id);
            label_names.push(name.to_owned());
            id
        };
        let mut parsed_filters = Vec::with_capacity(q.baseline_filters.len());
        for r in &q.baseline_filters {
            let id = add(&r.label) as usize;
            let parsed = CompactBaselineFilterBuilder::from_wire(&r.filter)
                .ok_or_else(|| "invalid compact baseline filter".to_owned())?;
            parsed_filters.push((id, parsed));
        }
        let mut mandatory: Vec<u16> = q.global_mandatory_labels.iter().map(|m| add(m)).collect();
        filters.resize_with(label_names.len(), || None);
        for (id, parsed) in parsed_filters {
            filters[id] = Some(parsed);
        }
        mandatory.sort_unstable();
        mandatory.dedup();
        let mut new_values: Vec<Option<ValueSketch>> = vec![None; label_names.len()];
        let mut absent_changed: Vec<bool> = vec![false; label_names.len()];
        let mut combo_counts: BTreeMap<Vec<u16>, u64> = BTreeMap::new();

        for tuple in tuples {
            if tuple.scope_id != q.scope_id || tuple.metric != q.metric {
                continue;
            }
            let mut changed = Vec::new();
            let mut seen = Vec::new();
            for (k, v) in &tuple.labels {
                let lid = if let Some(&id) = label_ids.get(k.as_str()) {
                    id
                } else {
                    let id = label_names.len() as u16;
                    label_ids.insert(k.as_str().into(), id);
                    label_names.push(k.clone());
                    filters.push(None);
                    new_values.push(None);
                    absent_changed.push(false);
                    id
                };
                let idx = lid as usize;
                seen.push(lid);
                let h = deterministic_hash64(v);
                if !filters[idx].as_ref().is_some_and(|f| f.contains_hash(h)) {
                    changed.push(lid);
                    new_values[idx]
                        .get_or_insert_with(ValueSketch::default)
                        .insert_hash(h);
                }
            }
            for &req_lid in &mandatory {
                if !seen.contains(&req_lid) {
                    changed.push(req_lid);
                    absent_changed[req_lid as usize] = true;
                }
            }
            changed.sort_unstable();
            changed.dedup();
            *combo_counts.entry(changed).or_default() += 1;
        }
        out.push(CompactMetricRefineResult {
            scope_id: q.scope_id,
            metric: q.metric.clone(),
            labels: label_names,
            combo_counts: combo_counts.into_iter().collect(),
            new_values: new_values
                .iter()
                .map(|o| o.as_ref().map(CompactValueSketch::from))
                .collect(),
            absent_changed: absent_changed
                .iter()
                .enumerate()
                .filter_map(|(i, &b)| b.then_some(i as u16))
                .collect(),
        });
    }
    Ok(out)
}

/// Applies Round-2 refined attribution results back onto one node's `exact_compact_metrics`.
pub(crate) fn apply_compact_refine_results(
    entries: &mut [CompactMetricAttributionEntry],
    results: &[CompactMetricRefineResult],
) {
    for res in results {
        let Some(entry) = entries
            .iter_mut()
            .find(|e| e.scope_id == res.scope_id && e.metric == res.metric)
        else {
            continue;
        };
        let mut label_to_idx: FastHashMap<String, u16> = entry
            .labels
            .iter()
            .enumerate()
            .map(|(i, l)| (l.label.clone(), i as u16))
            .collect();
        for l in &mut entry.labels {
            l.local_new_values = None;
            l.local_absent_changed = false;
        }
        let mut res_to_entry: Vec<u16> = Vec::with_capacity(res.labels.len());
        for lname in &res.labels {
            let idx = if let Some(&existing) = label_to_idx.get(lname) {
                existing
            } else {
                let next = entry.labels.len() as u16;
                entry.labels.push(CompactLabelSummary {
                    label: lname.clone(),
                    ..CompactLabelSummary::default()
                });
                label_to_idx.insert(lname.clone(), next);
                next
            };
            res_to_entry.push(idx);
        }
        for (i, nv) in res.new_values.iter().enumerate() {
            if let (Some(sk), Some(&dst)) = (nv, res_to_entry.get(i)) {
                entry.labels[dst as usize].local_new_values = Some(sk.clone());
            }
        }
        for &abs_idx in &res.absent_changed {
            if let Some(&dst) = res_to_entry.get(abs_idx as usize) {
                entry.labels[dst as usize].local_absent_changed = true;
            }
        }
        let mut remapped: BTreeMap<Vec<u16>, u64> = BTreeMap::new();
        for (combo, count) in &res.combo_counts {
            let mut mapped: Vec<u16> = combo
                .iter()
                .filter_map(|&idx| res_to_entry.get(idx as usize).copied())
                .collect();
            mapped.sort_unstable();
            mapped.dedup();
            *remapped.entry(mapped).or_default() += *count;
        }
        entry.local_combo_counts = remapped.into_iter().collect();
    }
}

/// Plans per-snapshot Round-2 cross-primary refinement queries ONLY for `(scope, metric)` entries
/// with established multi-primary baselines where a node's local baseline is not already globally complete.
/// Returns `BTreeMap<snapshot_index, Vec<CompactMetricRefineQuery>>`.
pub(crate) fn plan_compact_refinement(
    snapshots: &[NodeGovernanceSnapshot],
    window_secs: u64,
    cut_ms: i64,
) -> BTreeMap<usize, Vec<CompactMetricRefineQuery>> {
    let window_ms = (window_secs as i64).saturating_mul(1000);
    let bucket_start_ms = governance_window_start_ms(cut_ms, window_ms);
    let continuous_since_ms = snapshots.iter().filter_map(|s| s.continuous_since_ms).max();
    if continuous_since_ms.is_none_or(|c| c > bucket_start_ms) {
        return BTreeMap::new();
    }

    let mut incomplete_scopes: BTreeSet<u32> = BTreeSet::new();
    for snap in snapshots {
        if let Some(inc) = &snap.exact_incomplete_scopes {
            incomplete_scopes.extend(inc.iter().copied());
        }
    }

    // Group entries per `(scope_id, metric)` across snapshots.
    let mut by_metric: BTreeMap<(u32, String), Vec<(usize, &CompactMetricAttributionEntry)>> =
        BTreeMap::new();
    for (snap_idx, snap) in snapshots.iter().enumerate() {
        if let Some(entries) = &snap.exact_compact_metrics {
            for e in entries {
                if incomplete_scopes.contains(&e.scope_id) {
                    continue;
                }
                by_metric
                    .entry((e.scope_id, e.metric.clone()))
                    .or_default()
                    .push((snap_idx, e));
            }
        }
    }

    let mut plan: BTreeMap<usize, Vec<CompactMetricRefineQuery>> = BTreeMap::new();
    for ((scope_id, metric), node_entries) in by_metric {
        let total_baseline: u64 = node_entries
            .iter()
            .map(|(_, e)| e.baseline_series_count)
            .sum();
        let total_created: u64 = node_entries
            .iter()
            .map(|(_, e)| e.created_series_count)
            .sum();
        if total_baseline == 0 || total_created == 0 {
            continue;
        }

        // Compute global mandatory labels and global merged baseline filters.
        let mut label_base_counts: BTreeMap<String, u64> = BTreeMap::new();
        let mut global_filters: BTreeMap<String, CompactBaselineFilterBuilder> = BTreeMap::new();
        for (_, e) in &node_entries {
            if e.baseline_series_count == 0 {
                continue;
            }
            for l in &e.labels {
                if l.baseline_series_with_label > 0 {
                    *label_base_counts.entry(l.label.clone()).or_default() +=
                        l.baseline_series_with_label;
                }
                if let Some(wire) = &l.baseline_filter {
                    if let Some(parsed) = CompactBaselineFilterBuilder::from_wire(wire) {
                        global_filters
                            .entry(l.label.clone())
                            .and_modify(|dst| {
                                dst.merge(&parsed, COMPACT_BASELINE_MERGED_EXACT_CAP);
                            })
                            .or_insert(parsed);
                    }
                }
            }
        }
        let global_mandatory: BTreeSet<String> = label_base_counts
            .iter()
            .filter_map(|(k, &cnt)| (cnt == total_baseline).then_some(k.clone()))
            .collect();

        // Check if any Bloom filters need folding so one query always fits under 48 KiB.
        let bloom_cnt = global_filters
            .values()
            .filter(|f| matches!(f, CompactBaselineFilterBuilder::Bloom { .. }))
            .count();
        if bloom_cnt >= 2 {
            // Keep total base64 Bloom payload for one metric <= 32 KiB.
            let max_bits_per_bloom = (196_608u32 / (bloom_cnt as u32))
                .next_power_of_two()
                .clamp(COMPACT_BLOOM_MIN_BITS, COMPACT_BLOOM_DEFAULT_BITS);
            // Round down to power of two <= budget.
            let target_bits = if (max_bits_per_bloom as usize / 8) * bloom_cnt > 24 * 1024 {
                (max_bits_per_bloom / 2).max(COMPACT_BLOOM_MIN_BITS)
            } else {
                max_bits_per_bloom
            };
            for f in global_filters.values_mut() {
                f.fold_bloom_to(target_bits);
            }
        }

        let mut wire_filters: Option<Vec<CompactLabelBaselineRef>> = None;
        for (snap_idx, e) in &node_entries {
            if e.created_series_count == 0 {
                continue;
            }
            // Fast skip 1: this node owns 100% of the metric's baseline.
            if e.baseline_series_count == total_baseline {
                continue;
            }
            // Fast skip 2: local baseline already covers 100% of global mandatory labels and
            // every global exact baseline value set.
            let local_covered = if e.baseline_series_count > 0 {
                let local_mandatory: BTreeSet<&str> = e
                    .labels
                    .iter()
                    .filter(|l| l.baseline_series_with_label == e.baseline_series_count)
                    .map(|l| l.label.as_str())
                    .collect();
                let mandatory_matches = local_mandatory.len() == global_mandatory.len()
                    && global_mandatory
                        .iter()
                        .all(|m| local_mandatory.contains(m.as_str()));
                if !mandatory_matches {
                    false
                } else {
                    global_filters.iter().all(|(lname, gf)| {
                        e.labels
                            .iter()
                            .find(|l| l.label == *lname)
                            .and_then(|l| l.baseline_filter.as_ref())
                            .and_then(CompactBaselineFilterBuilder::from_wire)
                            .is_some_and(|lf| gf.is_exact_subset_of(&lf))
                    })
                }
            } else {
                false
            };
            if local_covered {
                continue;
            }
            let filters_vec = wire_filters.get_or_insert_with(|| {
                global_filters
                    .iter()
                    .map(|(label, f)| CompactLabelBaselineRef {
                        label: label.clone(),
                        filter: f.to_wire(),
                    })
                    .collect()
            });
            plan.entry(*snap_idx)
                .or_default()
                .push(CompactMetricRefineQuery {
                    scope_id,
                    metric: metric.clone(),
                    global_mandatory_labels: global_mandatory.iter().cloned().collect(),
                    baseline_filters: filters_vec.clone(),
                });
        }
    }
    plan
}

/// Splits Round-2 refinement queries into bounded batches each fitting within `max_batch_bytes`
/// so every RPC 34 request stays strictly below the 64 KiB request frame limit.
pub(crate) fn chunk_compact_refine_queries(
    queries: Vec<CompactMetricRefineQuery>,
    max_batch_bytes: usize,
) -> Result<Vec<Vec<CompactMetricRefineQuery>>, String> {
    let limit = max_batch_bytes.max(4 * 1024);
    let mut batches: Vec<Vec<CompactMetricRefineQuery>> = Vec::new();
    let mut cur: Vec<CompactMetricRefineQuery> = Vec::new();
    let mut cur_bytes = 0usize;
    let mut dummy = 0usize;
    for q in queries {
        let q_len = json_encoded_len(&q, &mut dummy)?.saturating_add(2);
        if !cur.is_empty() && cur_bytes.saturating_add(q_len) > limit {
            batches.push(std::mem::take(&mut cur));
            cur_bytes = 0;
        }
        cur.push(q);
        cur_bytes = cur_bytes.saturating_add(q_len);
    }
    if !cur.is_empty() {
        batches.push(cur);
    }
    Ok(batches)
}

/// Projection mode for negotiated v2 RPC 34 (`CARDINALITY_STATUS`) requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum GovernanceProjection {
    Summary,
    ExactAttributionPage,
    BaselineLookup,
}

/// Auth-bound pagination cursor for v2 RPC 34 snapshots (validated on every page request).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct GovernancePageCursor {
    pub snapshot_id: u64,
    pub scope_filter_hash: u64,
    pub window_ms: i64,
    pub cut_ms: i64,
    pub page_index: usize,
    pub expires_at_ms: i64,
}

/// Cross-primary batch existence lookup query (for eliminating values already in another primary's baseline).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BaselineValueQuery {
    pub scope_id: u32,
    pub metric: String,
    pub label: String,
    pub values: Vec<Vec<u8>>,
}

/// Serializable `(scope_id, metric) -> MetricBaselineSummary` entry (JSON-safe without tuple map keys).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MetricBaselinePageEntry {
    pub scope_id: u32,
    pub metric: String,
    pub summary: MetricBaselineSummary,
}

/// Primary ranking order for `/api/v1/status/cardinality` `top_*` arrays (W8(a)).
/// Independent `top_*_by_rate` arrays are always emitted alongside `top_*` before truncation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum GovernanceSortOrder {
    #[default]
    Active,
    NewSeriesRate,
}

impl GovernanceSortOrder {
    #[inline]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::NewSeriesRate => "new_series_rate",
        }
    }
}

/// S4 coverage & continuity metadata emitted by `/api/v1/status/cardinality`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct GovernanceCoverage {
    pub requested_window_seconds: u64,
    pub bucket_start_ms: i64,
    pub effective_start_ms: i64,
    pub as_of_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuous_since_ms: Option<i64>,
    pub covered_seconds: u64,
    pub coverage_ratio: f64,
    pub window_complete: bool,
    pub baseline_complete: bool,
    #[serde(default)]
    pub history_complete: bool,
    #[serde(default)]
    pub current_minute_in_progress: bool,
    #[serde(default)]
    pub coverage_status: String,
}

#[allow(clippy::too_many_arguments)]
fn build_governance_coverage(
    window_secs: u64,
    cut_ms: i64,
    continuous_since_ms: Option<i64>,
    partial: bool,
    any_missing_node: bool,
    all_v2: bool,
    baseline_complete: bool,
) -> GovernanceCoverage {
    let window_ms = (window_secs as i64).saturating_mul(1000);
    let bucket_start_ms = governance_window_start_ms(cut_ms, window_ms);
    let missing = partial || any_missing_node;
    let effective_start_ms = if missing {
        cut_ms
    } else {
        continuous_since_ms.map_or(cut_ms, |c| bucket_start_ms.max(c))
    };
    let covered_seconds = if missing || effective_start_ms >= cut_ms {
        0
    } else {
        ((cut_ms.saturating_sub(effective_start_ms)) / 1000)
            .min(window_secs as i64)
            .max(0) as u64
    };
    let coverage_ratio =
        round3((covered_seconds as f64 / window_secs.max(1) as f64).clamp(0.0, 1.0));
    let history_complete = !missing && continuous_since_ms.is_some_and(|c| c <= bucket_start_ms);
    let window_complete = !missing
        && all_v2
        && effective_start_ms <= bucket_start_ms
        && covered_seconds >= window_secs;
    let current_minute_in_progress = history_complete && baseline_complete && !window_complete;
    let coverage_status = if missing {
        "partial_nodes"
    } else if !history_complete {
        "history_gap"
    } else if !baseline_complete {
        "baseline_incomplete"
    } else if window_complete {
        "complete"
    } else {
        "current_minute_in_progress"
    };
    GovernanceCoverage {
        requested_window_seconds: window_secs,
        bucket_start_ms,
        effective_start_ms,
        as_of_ms: cut_ms,
        continuous_since_ms,
        covered_seconds,
        coverage_ratio,
        window_complete,
        baseline_complete,
        history_complete,
        current_minute_in_progress,
        coverage_status: coverage_status.to_owned(),
    }
}

/// Computes a deterministic hash binding a pagination cursor to the exact authorized scope set.
pub(crate) fn compute_scope_filter_hash(scopes: Option<&[u32]>) -> u64 {
    let Some(ids) = scopes else {
        return 0x517c_c1b7_2722_0a95;
    };
    let mut sorted: Vec<u32> = ids.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut bytes = Vec::with_capacity(sorted.len() * 4 + 1);
    bytes.push(1);
    for id in sorted {
        bytes.extend_from_slice(&id.to_le_bytes());
    }
    deterministic_hash64(&bytes)
}

/// Computes the unified bucket window start `S` for cutoff `T` and window length `window_ms` (REPORT.md §2.1).
pub(crate) fn governance_window_start_ms(cut_ms: i64, window_ms: i64) -> i64 {
    let window_buckets = (window_ms.max(CHURN_BUCKET_MS) + CHURN_BUCKET_MS - 1)
        .div_euclid(CHURN_BUCKET_MS)
        .clamp(1, MAX_CHURN_BUCKETS);
    let t_min = cut_ms.div_euclid(CHURN_BUCKET_MS);
    t_min
        .saturating_sub(window_buckets - 1)
        .saturating_mul(CHURN_BUCKET_MS)
}

/// Evaluates cross-primary batch baseline existence queries against exact canonical byte sets.
pub(crate) fn evaluate_baseline_queries(
    baselines: &BTreeMap<(u32, String), MetricBaselineSummary>,
    queries: &[BaselineValueQuery],
) -> Vec<Vec<bool>> {
    queries
        .iter()
        .map(|q| {
            let label_vals = baselines
                .get(&(q.scope_id, q.metric.clone()))
                .and_then(|m| m.label_values.get(&q.label));
            q.values
                .iter()
                .map(|val| label_vals.is_some_and(|lv| lv.values.contains(val)))
                .collect()
        })
        .collect()
}

pub(crate) struct CachedGovernanceSnapshot {
    scope_filter_hash: u64,
    window_ms: i64,
    cut_ms: i64,
    expires_at_ms: i64,
    approx_bytes: usize,
    pages: Vec<NodeGovernanceSnapshot>,
    baselines: BTreeMap<(u32, String), MetricBaselineSummary>,
    compact_blocks: Option<Arc<BTreeMap<ScopeId, ScopeWindowBlocks>>>,
}

/// Bounded ephemeral cache for lock-free v2 RPC 34 pagination and cross-primary baseline lookups.
#[derive(Default)]
pub(crate) struct GovernanceSnapshotCache {
    next_id: u64,
    total_bytes: usize,
    entries: BTreeMap<u64, CachedGovernanceSnapshot>,
}

impl GovernanceSnapshotCache {
    pub(crate) fn next_snapshot_id(&mut self) -> u64 {
        self.next_id = self.next_id.wrapping_add(1).max(1);
        self.next_id
    }

    pub(crate) fn prune_expired(&mut self, now_ms: i64) {
        let expired: Vec<u64> = self
            .entries
            .iter()
            .filter(|(_, e)| now_ms > e.expires_at_ms)
            .map(|(&id, _)| id)
            .collect();
        for id in expired {
            if let Some(removed) = self.entries.remove(&id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
            }
        }
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert(
        &mut self,
        snapshot_id: u64,
        scope_filter_hash: u64,
        window_ms: i64,
        cut_ms: i64,
        expires_at_ms: i64,
        pages: Vec<NodeGovernanceSnapshot>,
        baselines: BTreeMap<(u32, String), MetricBaselineSummary>,
        now_ms: i64,
    ) {
        let mut encoded_bytes = 0usize;
        let approx_bytes: usize = pages
            .iter()
            .map(|p| json_encoded_len(p, &mut encoded_bytes).unwrap_or(0))
            .sum();
        let _ = self.insert_with_size(
            snapshot_id,
            scope_filter_hash,
            window_ms,
            cut_ms,
            expires_at_ms,
            pages,
            baselines,
            approx_bytes,
            now_ms,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_with_size(
        &mut self,
        snapshot_id: u64,
        scope_filter_hash: u64,
        window_ms: i64,
        cut_ms: i64,
        expires_at_ms: i64,
        pages: Vec<NodeGovernanceSnapshot>,
        baselines: BTreeMap<(u32, String), MetricBaselineSummary>,
        approx_bytes: usize,
        now_ms: i64,
    ) -> Result<Vec<CachedGovernanceSnapshot>, String> {
        let mut evicted = Vec::new();
        let expired: Vec<u64> = self
            .entries
            .iter()
            .filter_map(|(&id, entry)| (now_ms > entry.expires_at_ms).then_some(id))
            .collect();
        for id in expired {
            if let Some(removed) = self.entries.remove(&id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
                evicted.push(removed);
            }
        }
        if approx_bytes > GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES {
            return Err("governance snapshot exceeds cache byte budget".to_owned());
        }
        while self.entries.len() >= GOVERNANCE_SNAPSHOT_CACHE_MAX_ENTRIES
            || self.total_bytes.saturating_add(approx_bytes) > GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES
        {
            let Some((&oldest_id, _)) = self.entries.first_key_value() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest_id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
                evicted.push(removed);
            }
        }
        self.total_bytes = self.total_bytes.saturating_add(approx_bytes);
        self.entries.insert(
            snapshot_id,
            CachedGovernanceSnapshot {
                scope_filter_hash,
                window_ms,
                cut_ms,
                expires_at_ms,
                approx_bytes,
                pages,
                baselines,
                compact_blocks: None,
            },
        );
        Ok(evicted)
    }

    /// Inserts a compact v2 snapshot (with optional lightweight `ScopeWindowBlocks` for Round-2
    /// cross-primary refinement) while strictly enforcing `GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_compact_with_size(
        &mut self,
        snapshot_id: u64,
        scope_filter_hash: u64,
        window_ms: i64,
        cut_ms: i64,
        expires_at_ms: i64,
        pages: Vec<NodeGovernanceSnapshot>,
        compact_blocks: Option<Arc<BTreeMap<ScopeId, ScopeWindowBlocks>>>,
        approx_bytes: usize,
        now_ms: i64,
    ) -> Result<Vec<CachedGovernanceSnapshot>, String> {
        let mut evicted = self.insert_with_size(
            snapshot_id,
            scope_filter_hash,
            window_ms,
            cut_ms,
            expires_at_ms,
            pages,
            BTreeMap::new(),
            approx_bytes,
            now_ms,
        )?;
        if let Some(entry) = self.entries.get_mut(&snapshot_id) {
            entry.compact_blocks = compact_blocks;
        }
        evicted.shrink_to_fit();
        Ok(evicted)
    }

    pub(crate) fn get_compact_blocks(
        &mut self,
        snapshot_id: u64,
        expected_scope_hash: u64,
        expected_window_ms: i64,
        expected_cut_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<Arc<BTreeMap<ScopeId, ScopeWindowBlocks>>, String> {
        self.prune_expired(now_ms);
        let Some(entry) = self.entries.get(&snapshot_id) else {
            return Err("governance compact snapshot expired or unknown".to_owned());
        };
        if entry.scope_filter_hash != expected_scope_hash
            || entry.window_ms != expected_window_ms
            || expected_cut_ms.is_some_and(|c| c != entry.cut_ms)
            || now_ms > entry.expires_at_ms
        {
            return Err("governance compact snapshot unauthorized or mismatched".to_owned());
        }
        entry
            .compact_blocks
            .clone()
            .ok_or_else(|| "governance snapshot missing compact blocks".to_owned())
    }

    /// Validates cursor authorization, window, cut, and expiry, then returns the requested page.
    /// Entries remain available for concurrent readers or retries until TTL expiry or bounded eviction.
    pub(crate) fn get_page(
        &mut self,
        cursor: &GovernancePageCursor,
        expected_scope_hash: u64,
        expected_window_ms: i64,
        expected_cut_ms: Option<i64>,
        now_ms: i64,
    ) -> Result<NodeGovernanceSnapshot, String> {
        self.prune_expired(now_ms);
        let Some(entry) = self.entries.get(&cursor.snapshot_id) else {
            return Err("governance snapshot cursor expired or unknown".to_owned());
        };
        if entry.scope_filter_hash != expected_scope_hash
            || cursor.scope_filter_hash != expected_scope_hash
            || entry.window_ms != expected_window_ms
            || cursor.window_ms != expected_window_ms
            || expected_cut_ms.is_some_and(|c| c != entry.cut_ms || c != cursor.cut_ms)
            || now_ms > entry.expires_at_ms
            || now_ms > cursor.expires_at_ms
        {
            return Err("governance snapshot cursor unauthorized or mismatched".to_owned());
        }
        entry
            .pages
            .get(cursor.page_index)
            .cloned()
            .ok_or_else(|| "governance snapshot page index out of bounds".to_owned())
    }

    pub(crate) fn lookup_baselines(
        &mut self,
        snapshot_id: u64,
        expected_scope_hash: u64,
        queries: &[BaselineValueQuery],
        now_ms: i64,
    ) -> Option<Vec<Vec<bool>>> {
        self.prune_expired(now_ms);
        let entry = self.entries.get(&snapshot_id)?;
        if entry.scope_filter_hash != expected_scope_hash || now_ms > entry.expires_at_ms {
            return None;
        }
        Some(evaluate_baseline_queries(&entry.baselines, queries))
    }
}

pub(crate) const MAX_GOVERNANCE_PAGES_PER_NODE: usize = 64;
/// Wire `Result::Ok(...)` JSON envelope overhead (`{"Ok":` + `}`).
const GOVERNANCE_RESULT_ENVELOPE_BYTES: usize = 7;

struct JsonByteCounter(usize);

impl std::io::Write for JsonByteCounter {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json_encoded_len<T: Serialize>(value: &T, total_counter: &mut usize) -> Result<usize, String> {
    let mut counter = JsonByteCounter(0);
    serde_json::to_writer(&mut counter, value)
        .map_err(|e| format!("encode governance page: {e}"))?;
    *total_counter = total_counter.saturating_add(counter.0);
    Ok(counter.0)
}

/// Slices a v2 governance response into pages strictly bounded by actual serialized JSON bytes
/// (`<= effective_budget`, default 1 MiB, hard ceiling `< 8 MiB`) in O(final bytes + pages) time.
/// Splits oversized single-metric baseline summaries across chunks without double-counting
/// `baseline_series_count`.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn slice_governance_v2_pages(
    base_summary: NodeGovernanceSnapshot,
    baselines: BTreeMap<(u32, String), MetricBaselineSummary>,
    created: Vec<SeriesLabelTuple>,
    incomplete_scopes: Vec<u32>,
    cut_ms: i64,
    continuous_since_ms: i64,
    snapshot_id: u64,
    scope_filter_hash: u64,
    window_ms: i64,
    expires_at_ms: i64,
    requested_byte_budget: Option<usize>,
) -> Result<Vec<NodeGovernanceSnapshot>, String> {
    let (pages, _, _) = slice_governance_v2_pages_cancellable(
        base_summary,
        baselines,
        created,
        incomplete_scopes,
        cut_ms,
        continuous_since_ms,
        snapshot_id,
        scope_filter_hash,
        window_ms,
        expires_at_ms,
        requested_byte_budget,
        &mut || false,
    )?;
    Ok(pages)
}

/// Linear single-pass O(final bytes + pages) v2 governance page slicer with cooperative
/// cancellation and exact wire/encoded byte accounting.
/// Returns `(pages, total_wire_bytes, total_serializer_bytes)`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn slice_governance_v2_pages_cancellable(
    mut base_summary: NodeGovernanceSnapshot,
    baselines: BTreeMap<(u32, String), MetricBaselineSummary>,
    created: Vec<SeriesLabelTuple>,
    incomplete_scopes: Vec<u32>,
    cut_ms: i64,
    continuous_since_ms: i64,
    snapshot_id: u64,
    scope_filter_hash: u64,
    window_ms: i64,
    expires_at_ms: i64,
    requested_byte_budget: Option<usize>,
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<(Vec<NodeGovernanceSnapshot>, usize, usize), String> {
    let hard_cap = GOVERNANCE_RPC_HARD_MAX_BYTES - GOVERNANCE_RPC_SAFETY_MARGIN_BYTES;
    let budget = requested_byte_budget
        .unwrap_or(GOVERNANCE_RPC_TARGET_PAGE_BYTES)
        .clamp(4 * 1024, hard_cap);
    let mut total_encoded_bytes = 0usize;

    let check_abort = |step: usize, abort: &mut dyn FnMut() -> bool| -> Result<(), String> {
        if step & 0xff == 0 && abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        Ok(())
    };

    // Exact worst-case overhead of `,"next_cursor":<cursor>` plus `{"Ok":...}` reply envelope.
    let sample_cursor = GovernancePageCursor {
        snapshot_id,
        scope_filter_hash,
        window_ms,
        cut_ms,
        page_index: MAX_GOVERNANCE_PAGES_PER_NODE,
        expires_at_ms,
    };
    let cursor_overhead =
        15usize.saturating_add(json_encoded_len(&sample_cursor, &mut total_encoded_bytes)?);
    let page_limit = budget.saturating_sub(cursor_overhead + GOVERNANCE_RESULT_ENVELOPE_BYTES);

    // Stream baseline entries into bounded atomic chunks linearly (never re-encoding a huge metric).
    let chunk_target = (page_limit / 2).max(1024);
    let mut baseline_items: Vec<MetricBaselinePageEntry> = Vec::new();
    let mut step = 0usize;
    for ((scope_id, metric), summary) in baselines {
        check_abort(step, should_abort)?;
        step += 1;
        let metric_header_bytes =
            96usize.saturating_add(json_encoded_len(&metric, &mut total_encoded_bytes)?);
        let mut remaining_count = summary.baseline_series_count;
        let mut cur_map: BTreeMap<String, BaselineLabelValues> = BTreeMap::new();
        let mut cur_bytes = metric_header_bytes;

        for (lname, lv) in summary.label_values {
            let lname_overhead =
                40usize.saturating_add(json_encoded_len(&lname, &mut total_encoded_bytes)?);
            let mut val_iter = lv.values.into_iter().peekable();
            let mut series_with_lbl = lv.series_with_label;
            while val_iter.peek().is_some() || series_with_lbl > 0 {
                check_abort(step, should_abort)?;
                step += 1;
                if !cur_map.is_empty() && cur_bytes.saturating_add(lname_overhead) > chunk_target {
                    baseline_items.push(MetricBaselinePageEntry {
                        scope_id,
                        metric: metric.clone(),
                        summary: MetricBaselineSummary {
                            baseline_series_count: remaining_count,
                            label_values: std::mem::take(&mut cur_map),
                        },
                    });
                    remaining_count = 0;
                    cur_bytes = metric_header_bytes;
                }
                cur_bytes = cur_bytes.saturating_add(lname_overhead);
                let mut chunk_vals = BTreeSet::new();
                while let Some(val_ref) = val_iter.peek() {
                    check_abort(step, should_abort)?;
                    step += 1;
                    let v_len =
                        json_encoded_len(val_ref, &mut total_encoded_bytes)?.saturating_add(1);
                    if !chunk_vals.is_empty() && cur_bytes.saturating_add(v_len) > chunk_target {
                        break;
                    }
                    if let Some(val) = val_iter.next() {
                        cur_bytes = cur_bytes.saturating_add(v_len);
                        chunk_vals.insert(val);
                    }
                }
                cur_map.insert(
                    lname.clone(),
                    BaselineLabelValues {
                        series_with_label: series_with_lbl,
                        values: chunk_vals,
                    },
                );
                series_with_lbl = 0;
                if val_iter.peek().is_some() || cur_bytes >= chunk_target {
                    baseline_items.push(MetricBaselinePageEntry {
                        scope_id,
                        metric: metric.clone(),
                        summary: MetricBaselineSummary {
                            baseline_series_count: remaining_count,
                            label_values: std::mem::take(&mut cur_map),
                        },
                    });
                    remaining_count = 0;
                    cur_bytes = metric_header_bytes;
                }
            }
        }
        if !cur_map.is_empty() || remaining_count > 0 {
            baseline_items.push(MetricBaselinePageEntry {
                scope_id,
                metric,
                summary: MetricBaselineSummary {
                    baseline_series_count: remaining_count,
                    label_values: cur_map,
                },
            });
        }
    }

    // Reserve base metadata on Page 0; pack the four variable-length lists linearly.
    let extra_active_schemas = std::mem::take(&mut base_summary.active_schemas);
    let extra_churn_scopes = std::mem::take(&mut base_summary.churn_scopes);
    base_summary.accepted_version = Some(GOVERNANCE_RPC_PROTOCOL_V2);
    base_summary.cut_ms = Some(cut_ms);
    base_summary.continuous_since_ms = Some(continuous_since_ms);
    base_summary.snapshot_id = Some(snapshot_id);
    base_summary.exact_incomplete_scopes =
        (!incomplete_scopes.is_empty()).then_some(incomplete_scopes);

    let base_enabled = base_summary.enabled;
    let base_wall_ms = base_summary.wall_ms;
    let make_continuation = || NodeGovernanceSnapshot {
        enabled: base_enabled,
        wall_ms: base_wall_ms,
        accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
        cut_ms: Some(cut_ms),
        continuous_since_ms: Some(continuous_since_ms),
        snapshot_id: Some(snapshot_id),
        ..NodeGovernanceSnapshot::default()
    };

    let mut cur_len = json_encoded_len(&base_summary, &mut total_encoded_bytes)?;
    if cur_len > page_limit {
        return Err("governance base summary exceeds page byte budget".to_owned());
    }
    let cont_base_len = json_encoded_len(&make_continuation(), &mut total_encoded_bytes)?;
    if cont_base_len > page_limit {
        return Err("governance base summary exceeds page byte budget".to_owned());
    }

    let mut pages: Vec<NodeGovernanceSnapshot> = vec![base_summary];

    // Helper: roll to a new continuation page while enforcing the 64-page protocol ceiling.
    let open_next_page = |pages: &mut Vec<NodeGovernanceSnapshot>,
                          item_cost_on_empty: usize,
                          oversize_err: &str|
     -> Result<usize, String> {
        if cont_base_len.saturating_add(item_cost_on_empty) > page_limit {
            return Err(oversize_err.to_owned());
        }
        if pages.len() >= MAX_GOVERNANCE_PAGES_PER_NODE {
            return Err("governance response exceeds maximum page count".to_owned());
        }
        pages.push(make_continuation());
        Ok(cont_base_len.saturating_add(item_cost_on_empty))
    };

    // 1. Pack active_schemas ("active_schemas":[] is always serialized in base JSON).
    for item in extra_active_schemas {
        check_abort(step, should_abort)?;
        step += 1;
        let item_len = json_encoded_len(&item, &mut total_encoded_bytes)?;
        let cur = pages.last_mut().expect("non-empty pages");
        let delta = if cur.active_schemas.is_empty() {
            item_len
        } else {
            item_len.saturating_add(1)
        };
        if cur_len.saturating_add(delta) <= page_limit {
            cur.active_schemas.push(item);
            cur_len = cur_len.saturating_add(delta);
        } else {
            cur_len = open_next_page(
                &mut pages,
                item_len,
                "single active_schema entry exceeds page byte budget",
            )?;
            pages
                .last_mut()
                .expect("non-empty pages")
                .active_schemas
                .push(item);
        }
    }

    // 2. Pack churn_scopes ("churn_scopes":[] is always serialized in base JSON).
    for item in extra_churn_scopes {
        check_abort(step, should_abort)?;
        step += 1;
        let item_len = json_encoded_len(&item, &mut total_encoded_bytes)?;
        let cur = pages.last_mut().expect("non-empty pages");
        let delta = if cur.churn_scopes.is_empty() {
            item_len
        } else {
            item_len.saturating_add(1)
        };
        if cur_len.saturating_add(delta) <= page_limit {
            cur.churn_scopes.push(item);
            cur_len = cur_len.saturating_add(delta);
        } else {
            cur_len = open_next_page(
                &mut pages,
                item_len,
                "single churn_scope entry exceeds page byte budget",
            )?;
            pages
                .last_mut()
                .expect("non-empty pages")
                .churn_scopes
                .push(item);
        }
    }

    // 3. Pack exact_baseline_page (`,"exact_baseline_page":[` + `]` = 25 bytes when first added).
    const BASELINE_FIELD_OPEN_BYTES: usize = 25;
    for item in baseline_items {
        check_abort(step, should_abort)?;
        step += 1;
        let item_len = json_encoded_len(&item, &mut total_encoded_bytes)?;
        let cur = pages.last_mut().expect("non-empty pages");
        let delta = if cur.exact_baseline_page.is_none() {
            BASELINE_FIELD_OPEN_BYTES.saturating_add(item_len)
        } else {
            item_len.saturating_add(1)
        };
        if cur_len.saturating_add(delta) <= page_limit {
            cur.exact_baseline_page
                .get_or_insert_with(Vec::new)
                .push(item);
            cur_len = cur_len.saturating_add(delta);
        } else {
            cur_len = open_next_page(
                &mut pages,
                BASELINE_FIELD_OPEN_BYTES.saturating_add(item_len),
                "single baseline entry exceeds page byte budget",
            )?;
            pages
                .last_mut()
                .expect("non-empty pages")
                .exact_baseline_page = Some(vec![item]);
        }
    }

    // 4. Pack exact_created_page (`,"exact_created_page":[` + `]` = 24 bytes when first added).
    const CREATED_FIELD_OPEN_BYTES: usize = 24;
    for item in created {
        check_abort(step, should_abort)?;
        step += 1;
        let item_len = json_encoded_len(&item, &mut total_encoded_bytes)?;
        let cur = pages.last_mut().expect("non-empty pages");
        let delta = if cur.exact_created_page.is_none() {
            CREATED_FIELD_OPEN_BYTES.saturating_add(item_len)
        } else {
            item_len.saturating_add(1)
        };
        if cur_len.saturating_add(delta) <= page_limit {
            cur.exact_created_page
                .get_or_insert_with(Vec::new)
                .push(item);
            cur_len = cur_len.saturating_add(delta);
        } else {
            cur_len = open_next_page(
                &mut pages,
                CREATED_FIELD_OPEN_BYTES.saturating_add(item_len),
                "single created series tuple exceeds page byte budget",
            )?;
            pages
                .last_mut()
                .expect("non-empty pages")
                .exact_created_page = Some(vec![item]);
        }
    }

    // Attach real cursors and verify every sealed page's exact wire size against budget & hard cap.
    let total_pages = pages.len();
    let mut total_wire_bytes = 0usize;
    for (idx, page) in pages.iter_mut().enumerate() {
        check_abort(idx, should_abort)?;
        if idx + 1 < total_pages {
            page.next_cursor = Some(GovernancePageCursor {
                snapshot_id,
                scope_filter_hash,
                window_ms,
                cut_ms,
                page_index: idx + 1,
                expires_at_ms,
            });
        }
        let actual_len = json_encoded_len(page, &mut total_encoded_bytes)?;
        if actual_len.saturating_add(GOVERNANCE_RESULT_ENVELOPE_BYTES) > budget
            || actual_len.saturating_add(GOVERNANCE_RESULT_ENVELOPE_BYTES) > hard_cap
        {
            return Err(format!(
                "sealed governance page {idx} wire size {actual_len} exceeds page byte budget {budget}"
            ));
        }
        total_wire_bytes = total_wire_bytes.saturating_add(actual_len);
    }

    Ok((pages, total_wire_bytes, total_encoded_bytes))
}

/// Linear single-pass compact v2 governance page slicer. Packs `active_schemas`, `churn_scopes`,
/// and `exact_compact_metrics` strictly within `requested_byte_budget` (default 1 MiB, hard < 8 MiB).
#[allow(clippy::too_many_arguments)]
pub(crate) fn slice_governance_compact_pages_cancellable(
    mut base_summary: NodeGovernanceSnapshot,
    compact_metrics: Vec<CompactMetricAttributionEntry>,
    incomplete_scopes: Vec<u32>,
    cut_ms: i64,
    continuous_since_ms: i64,
    snapshot_id: u64,
    scope_filter_hash: u64,
    window_ms: i64,
    expires_at_ms: i64,
    requested_byte_budget: Option<usize>,
    should_abort: &mut dyn FnMut() -> bool,
) -> Result<(Vec<NodeGovernanceSnapshot>, usize, usize), String> {
    let hard_cap = GOVERNANCE_RPC_HARD_MAX_BYTES - GOVERNANCE_RPC_SAFETY_MARGIN_BYTES;
    let budget = requested_byte_budget
        .unwrap_or(GOVERNANCE_RPC_TARGET_PAGE_BYTES)
        .clamp(4 * 1024, hard_cap);
    let mut total_encoded_bytes = 0usize;

    let check_abort = |step: usize, abort: &mut dyn FnMut() -> bool| -> Result<(), String> {
        if step & 0xff == 0 && abort() {
            return Err("peer RPC deadline exceeded".to_owned());
        }
        Ok(())
    };

    let sample_cursor = GovernancePageCursor {
        snapshot_id,
        scope_filter_hash,
        window_ms,
        cut_ms,
        page_index: MAX_GOVERNANCE_PAGES_PER_NODE,
        expires_at_ms,
    };
    let cursor_overhead =
        15usize.saturating_add(json_encoded_len(&sample_cursor, &mut total_encoded_bytes)?);
    let page_limit = budget.saturating_sub(cursor_overhead + GOVERNANCE_RESULT_ENVELOPE_BYTES);

    let extra_active_schemas = std::mem::take(&mut base_summary.active_schemas);
    let extra_churn_scopes = std::mem::take(&mut base_summary.churn_scopes);
    base_summary.accepted_version = Some(GOVERNANCE_RPC_PROTOCOL_V2);
    base_summary.cut_ms = Some(cut_ms);
    base_summary.continuous_since_ms = Some(continuous_since_ms);
    base_summary.snapshot_id = Some(snapshot_id);
    base_summary.exact_compact_metrics = Some(Vec::new());
    base_summary.exact_incomplete_scopes =
        (!incomplete_scopes.is_empty()).then_some(incomplete_scopes);

    let base_enabled = base_summary.enabled;
    let base_wall_ms = base_summary.wall_ms;
    let make_continuation = || NodeGovernanceSnapshot {
        enabled: base_enabled,
        wall_ms: base_wall_ms,
        accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
        cut_ms: Some(cut_ms),
        continuous_since_ms: Some(continuous_since_ms),
        snapshot_id: Some(snapshot_id),
        ..NodeGovernanceSnapshot::default()
    };

    let mut cur_len = json_encoded_len(&base_summary, &mut total_encoded_bytes)?;
    if cur_len > page_limit {
        return Err("governance compact base summary exceeds page byte budget".to_owned());
    }
    let cont_base_len = json_encoded_len(&make_continuation(), &mut total_encoded_bytes)?;
    if cont_base_len > page_limit {
        return Err("governance compact base summary exceeds page byte budget".to_owned());
    }

    let mut pages: Vec<NodeGovernanceSnapshot> = vec![base_summary];
    let mut step = 0usize;

    let open_next_page = |pages: &mut Vec<NodeGovernanceSnapshot>,
                          item_cost_on_empty: usize,
                          oversize_err: &str|
     -> Result<usize, String> {
        if cont_base_len.saturating_add(item_cost_on_empty) > page_limit {
            return Err(oversize_err.to_owned());
        }
        if pages.len() >= MAX_GOVERNANCE_PAGES_PER_NODE {
            return Err("governance response exceeds maximum page count".to_owned());
        }
        pages.push(make_continuation());
        Ok(cont_base_len.saturating_add(item_cost_on_empty))
    };

    for item in extra_active_schemas {
        check_abort(step, should_abort)?;
        step += 1;
        let item_len = json_encoded_len(&item, &mut total_encoded_bytes)?;
        let cur = pages.last_mut().expect("non-empty pages");
        let delta = if cur.active_schemas.is_empty() {
            item_len
        } else {
            item_len.saturating_add(1)
        };
        if cur_len.saturating_add(delta) <= page_limit {
            cur.active_schemas.push(item);
            cur_len = cur_len.saturating_add(delta);
        } else {
            cur_len = open_next_page(
                &mut pages,
                item_len,
                "single active_schema entry exceeds page byte budget",
            )?;
            pages
                .last_mut()
                .expect("non-empty pages")
                .active_schemas
                .push(item);
        }
    }

    for item in extra_churn_scopes {
        check_abort(step, should_abort)?;
        step += 1;
        let item_len = json_encoded_len(&item, &mut total_encoded_bytes)?;
        let cur = pages.last_mut().expect("non-empty pages");
        let delta = if cur.churn_scopes.is_empty() {
            item_len
        } else {
            item_len.saturating_add(1)
        };
        if cur_len.saturating_add(delta) <= page_limit {
            cur.churn_scopes.push(item);
            cur_len = cur_len.saturating_add(delta);
        } else {
            cur_len = open_next_page(
                &mut pages,
                item_len,
                "single churn_scope entry exceeds page byte budget",
            )?;
            pages
                .last_mut()
                .expect("non-empty pages")
                .churn_scopes
                .push(item);
        }
    }

    // `,"exact_compact_metrics":[` + `]` = 27 bytes when first added on a continuation page.
    const COMPACT_FIELD_OPEN_BYTES: usize = 27;
    for item in compact_metrics {
        check_abort(step, should_abort)?;
        step += 1;
        let item_len = json_encoded_len(&item, &mut total_encoded_bytes)?;
        let cur = pages.last_mut().expect("non-empty pages");
        let delta = match &cur.exact_compact_metrics {
            None => COMPACT_FIELD_OPEN_BYTES.saturating_add(item_len),
            Some(v) if v.is_empty() => item_len,
            Some(_) => item_len.saturating_add(1),
        };
        if cur_len.saturating_add(delta) <= page_limit {
            cur.exact_compact_metrics
                .get_or_insert_with(Vec::new)
                .push(item);
            cur_len = cur_len.saturating_add(delta);
        } else {
            cur_len = open_next_page(
                &mut pages,
                COMPACT_FIELD_OPEN_BYTES.saturating_add(item_len),
                "single compact metric entry exceeds page byte budget",
            )?;
            pages
                .last_mut()
                .expect("non-empty pages")
                .exact_compact_metrics = Some(vec![item]);
        }
    }

    let total_pages = pages.len();
    let mut total_wire_bytes = 0usize;
    for (idx, page) in pages.iter_mut().enumerate() {
        check_abort(idx, should_abort)?;
        if idx + 1 < total_pages {
            page.next_cursor = Some(GovernancePageCursor {
                snapshot_id,
                scope_filter_hash,
                window_ms,
                cut_ms,
                page_index: idx + 1,
                expires_at_ms,
            });
        }
        let actual_len = json_encoded_len(page, &mut total_encoded_bytes)?;
        if actual_len.saturating_add(GOVERNANCE_RESULT_ENVELOPE_BYTES) > budget
            || actual_len.saturating_add(GOVERNANCE_RESULT_ENVELOPE_BYTES) > hard_cap
        {
            return Err(format!(
                "sealed compact governance page {idx} wire size {actual_len} exceeds page byte budget {budget}"
            ));
        }
        total_wire_bytes = total_wire_bytes.saturating_add(actual_len);
    }

    Ok((pages, total_wire_bytes, total_encoded_bytes))
}

/// Computes S4 cluster coverage and cross-primary exact attribution from collected node snapshots.
pub(crate) fn build_cluster_exact_attribution_and_coverage(
    snapshots: &[NodeGovernanceSnapshot],
    report: &GovernanceCollectionReport,
    window_secs: u64,
    cut_ms: i64,
) -> (Option<ExactClusterAttribution>, GovernanceCoverage) {
    let window_ms = (window_secs as i64).saturating_mul(1000);
    let bucket_start_ms = governance_window_start_ms(cut_ms, window_ms);
    let all_v2 = !snapshots.is_empty()
        && snapshots
            .iter()
            .all(|s| s.accepted_version == Some(GOVERNANCE_RPC_PROTOCOL_V2));
    let any_missing_node = report.failed_nodes > 0 || report.active_only_nodes > 0;
    let continuous_since_ms = snapshots.iter().filter_map(|s| s.continuous_since_ms).max();

    let mut budget_incomplete_scopes: BTreeSet<u32> = BTreeSet::new();
    let any_compact = all_v2 && snapshots.iter().any(|s| s.exact_compact_metrics.is_some());

    if all_v2 {
        for snap in snapshots {
            if let Some(inc) = &snap.exact_incomplete_scopes {
                budget_incomplete_scopes.extend(inc.iter().copied());
            }
        }
    }

    let baseline_complete_global = !report.partial
        && all_v2
        && !any_missing_node
        && continuous_since_ms.is_some_and(|c| c <= bucket_start_ms)
        && budget_incomplete_scopes.is_empty();

    let coverage = build_governance_coverage(
        window_secs,
        cut_ms,
        continuous_since_ms,
        report.partial,
        any_missing_node,
        all_v2,
        baseline_complete_global,
    );

    if !all_v2 {
        return (None, coverage);
    }

    if any_compact {
        let mut owned_legacy: Vec<Vec<CompactMetricAttributionEntry>> = Vec::new();
        for snap in snapshots {
            if snap.exact_compact_metrics.is_none() {
                owned_legacy.push(compact_entries_from_legacy_snapshot(snap));
            }
        }
        let mut by_metric: BTreeMap<(u32, String), Vec<&CompactMetricAttributionEntry>> =
            BTreeMap::new();
        let mut legacy_idx = 0usize;
        for snap in snapshots {
            let entries: &[CompactMetricAttributionEntry] = match &snap.exact_compact_metrics {
                Some(v) => v.as_slice(),
                None => {
                    let s = owned_legacy[legacy_idx].as_slice();
                    legacy_idx += 1;
                    s
                }
            };
            for e in entries {
                by_metric
                    .entry((e.scope_id, e.metric.clone()))
                    .or_default()
                    .push(e);
            }
        }

        let mut exact = ExactClusterAttribution::default();
        for ((scope_id, metric), entries) in by_metric {
            let total_new: u64 = entries.iter().map(|e| e.created_series_count).sum();
            if total_new == 0 {
                continue;
            }
            let total_baseline: u64 = entries.iter().map(|e| e.baseline_series_count).sum();
            let scope_complete = !report.partial
                && !any_missing_node
                && !budget_incomplete_scopes.contains(&scope_id)
                && continuous_since_ms.is_some_and(|c| c <= bucket_start_ms);
            let effective_complete = scope_complete
                || (!report.partial
                    && !any_missing_node
                    && !budget_incomplete_scopes.contains(&scope_id)
                    && total_baseline == 0);

            let mut out = ExactMetricAttribution {
                total_new,
                ..ExactMetricAttribution::default()
            };
            if !effective_complete {
                out.baseline_kind = BaselineKind::Incomplete;
                out.incomplete = total_new;
                exact.metrics.insert((scope_id, metric), out);
                continue;
            }

            if total_baseline == 0 {
                out.baseline_kind = BaselineKind::Initial;
                out.initial_new = total_new;
                let mut merged_sketches: BTreeMap<String, ValueSketch> = BTreeMap::new();
                for e in &entries {
                    for l in &e.labels {
                        if let Some(csk) = &l.created_values {
                            let sk = csk.to_value_sketch();
                            merged_sketches
                                .entry(l.label.clone())
                                .or_default()
                                .merge(&sk);
                        }
                    }
                }
                let mut multi_labels: Vec<(String, u64)> = Vec::new();
                for (lname, sk) in merged_sketches {
                    let cnt = sk.estimate();
                    out.distinct_new_values_by_label.insert(lname.clone(), cnt);
                    if cnt > 1 {
                        multi_labels.push((lname, 1));
                    }
                }
                if !multi_labels.is_empty() {
                    for (lname, share) in distribute_proportional(total_new, &multi_labels) {
                        if share > 0 {
                            out.initial_distribution.insert(lname, share);
                        }
                    }
                }
                exact.metrics.insert((scope_id, metric), out);
                continue;
            }

            // Established baseline across primaries: sum global `(combo, count)` before proportional split.
            out.baseline_kind = BaselineKind::Established;
            let mut global_combos: BTreeMap<Vec<String>, u64> = BTreeMap::new();
            let mut new_val_sketches: BTreeMap<String, ValueSketch> = BTreeMap::new();
            let mut absent_labels: BTreeSet<String> = BTreeSet::new();
            for e in &entries {
                if e.created_series_count == 0 {
                    continue;
                }
                for l in &e.labels {
                    if let Some(csk) = &l.local_new_values {
                        let sk = csk.to_value_sketch();
                        new_val_sketches
                            .entry(l.label.clone())
                            .or_default()
                            .merge(&sk);
                    }
                    if l.local_absent_changed {
                        absent_labels.insert(l.label.clone());
                    }
                }
                for (idx_combo, count) in &e.local_combo_counts {
                    let count = *count;
                    if count == 0 {
                        continue;
                    }
                    if idx_combo.is_empty() {
                        out.recombination = out.recombination.saturating_add(count);
                    } else {
                        let mut names: Vec<String> = idx_combo
                            .iter()
                            .filter_map(|&idx| e.labels.get(idx as usize).map(|l| l.label.clone()))
                            .collect();
                        names.sort_unstable();
                        names.dedup();
                        if names.is_empty() {
                            out.recombination = out.recombination.saturating_add(count);
                        } else {
                            if names.len() >= 2 {
                                for l in &names {
                                    *out.co_change_series_by_label.entry(l.clone()).or_default() +=
                                        count;
                                }
                            }
                            *global_combos.entry(names).or_default() += count;
                        }
                    }
                }
            }

            for (combo, count) in global_combos {
                let weights: Vec<(String, u64)> = combo.into_iter().map(|l| (l, 1)).collect();
                for (lname, votes) in distribute_proportional(count, &weights) {
                    if votes > 0 {
                        *out.by_label_churn.entry(lname).or_default() += votes;
                        out.attributed_churn = out.attributed_churn.saturating_add(votes);
                    }
                }
            }
            for (lname, sk) in new_val_sketches {
                let extra_absent = u64::from(absent_labels.contains(&lname));
                out.distinct_new_values_by_label
                    .insert(lname, sk.estimate().saturating_add(extra_absent));
            }
            for lname in absent_labels {
                out.distinct_new_values_by_label.entry(lname).or_insert(1);
            }
            debug_assert_eq!(out.attributed_churn + out.recombination, out.total_new);
            exact.metrics.insert((scope_id, metric), out);
        }
        return (Some(exact), coverage);
    }

    // Legacy v2 path (all peers returned raw `exact_baseline_page` + `exact_created_page`).
    let mut merged_baselines: BTreeMap<(u32, String), MetricBaselineSummary> = BTreeMap::new();
    let mut created_by_metric: BTreeMap<(u32, String), Vec<SeriesLabelTuple>> = BTreeMap::new();
    for snap in snapshots {
        if let Some(entries) = &snap.exact_baseline_page {
            for entry in entries {
                merged_baselines
                    .entry((entry.scope_id, entry.metric.clone()))
                    .or_default()
                    .merge(&entry.summary);
            }
        }
        if let Some(tuples) = &snap.exact_created_page {
            for tuple in tuples {
                created_by_metric
                    .entry((tuple.scope_id, tuple.metric.clone()))
                    .or_default()
                    .push(tuple.clone());
            }
        }
    }

    let mut exact = ExactClusterAttribution::default();
    let mut all_keys: BTreeSet<(u32, String)> = merged_baselines.keys().cloned().collect();
    all_keys.extend(created_by_metric.keys().cloned());
    for (scope_id, metric) in all_keys {
        let tuples = created_by_metric
            .get(&(scope_id, metric.clone()))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if tuples.is_empty() {
            continue;
        }
        let scope_complete = !report.partial
            && !any_missing_node
            && !budget_incomplete_scopes.contains(&scope_id)
            && continuous_since_ms.is_some_and(|c| c <= bucket_start_ms);
        let has_baseline = merged_baselines
            .get(&(scope_id, metric.clone()))
            .is_some_and(|b| b.baseline_series_count > 0);
        let effective_complete = scope_complete
            || (!report.partial
                && !any_missing_node
                && !budget_incomplete_scopes.contains(&scope_id)
                && !has_baseline);
        let attr = attribute_metric_exact(
            merged_baselines.get(&(scope_id, metric.clone())),
            effective_complete,
            tuples,
        );
        exact.metrics.insert((scope_id, metric), attr);
    }
    (Some(exact), coverage)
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
    /// Echoed protocol version (`Some(2)` for v2 peers; `None` for legacy v1 peers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_version: Option<u16>,
    /// Unified observation cut timestamp `T` applied on this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut_ms: Option<i64>,
    /// Conservative S4 continuity start timestamp on this node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuous_since_ms: Option<i64>,
    /// Ephemeral snapshot identifier for lock-free pagination and baseline lookups.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<u64>,
    /// Present when additional bounded pages remain for this snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<GovernancePageCursor>,
    /// Internal-only exact baseline dictionary slice (never exposed over HTTP).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_baseline_page: Option<Vec<MetricBaselinePageEntry>>,
    /// Internal-only exact created series label tuples slice (never exposed over HTTP).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_created_page: Option<Vec<SeriesLabelTuple>>,
    /// Scopes on this node whose minute-delta page budget overflowed within the requested window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_incomplete_scopes: Option<Vec<u32>>,
    /// Batch baseline existence check results (`GovernanceProjection::BaselineLookup`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_query_hits: Option<Vec<Vec<bool>>>,
    /// Internal-only compact per-metric attribution summaries (replaces raw tuples in compact mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_compact_metrics: Option<Vec<CompactMetricAttributionEntry>>,
    /// Internal-only Round-2 cross-primary refined attribution results.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_refine_results: Option<Vec<CompactMetricRefineResult>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct CardinalityStatusRpcRequest {
    pub window_ms: i64,
    pub scopes: Option<Vec<u32>>,
    /// Requested protocol version (`Some(2)` for negotiated v2 pagination; omitted for legacy v1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_version: Option<u16>,
    /// Unified gateway observation cut timestamp `T`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projection: Option<GovernanceProjection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<GovernancePageCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_budget: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_queries: Option<Vec<BaselineValueQuery>>,
    /// Enables compact aggregated attribution transfer (ignored by legacy v2 peers for safe fallback).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_mode: Option<bool>,
    /// Optional Round-2 cross-primary refinement queries for established multi-primary baselines.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_refine_queries: Option<Vec<CompactMetricRefineQuery>>,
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
    if let Some(entries) = &mut snap.exact_baseline_page {
        entries.retain(|e| scope_filter.contains(&ScopeId(e.scope_id)));
    }
    if let Some(tuples) = &mut snap.exact_created_page {
        tuples.retain(|t| scope_filter.contains(&ScopeId(t.scope_id)));
    }
    if let Some(inc) = &mut snap.exact_incomplete_scopes {
        inc.retain(|sid| scope_filter.contains(&ScopeId(*sid)));
    }
    if let Some(compact) = &mut snap.exact_compact_metrics {
        compact.retain(|e| scope_filter.contains(&ScopeId(e.scope_id)));
    }
    if let Some(refined) = &mut snap.compact_refine_results {
        refined.retain(|r| scope_filter.contains(&ScopeId(r.scope_id)));
    }
}

/// Aggregates primary governance snapshots across all storage nodes into the public
/// `/api/v1/status/cardinality` JSON response.
#[cfg(test)]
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

#[cfg(test)]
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
    aggregate_cluster_governance_exact(
        snapshots,
        scope_names,
        quota_config,
        default_limits,
        limit,
        window_secs,
        partial_flag,
        is_scoped,
        collection,
        None,
        None,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn aggregate_cluster_governance_exact(
    snapshots: &[NodeGovernanceSnapshot],
    scope_names: &BTreeMap<u32, String>,
    quota_config: &CardinalityConfig,
    default_limits: QuotaLimits,
    limit: usize,
    window_secs: u64,
    partial_flag: bool,
    is_scoped: bool,
    collection: Option<&GovernanceCollectionReport>,
    exact_attribution: Option<&ExactClusterAttribution>,
    coverage_override: Option<&GovernanceCoverage>,
) -> serde_json::Value {
    aggregate_cluster_governance_exact_sorted(
        snapshots,
        scope_names,
        quota_config,
        default_limits,
        limit,
        window_secs,
        partial_flag,
        is_scoped,
        collection,
        exact_attribution,
        coverage_override,
        GovernanceSortOrder::Active,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn aggregate_cluster_governance_exact_sorted(
    snapshots: &[NodeGovernanceSnapshot],
    scope_names: &BTreeMap<u32, String>,
    quota_config: &CardinalityConfig,
    default_limits: QuotaLimits,
    limit: usize,
    window_secs: u64,
    partial_flag: bool,
    is_scoped: bool,
    collection: Option<&GovernanceCollectionReport>,
    exact_attribution: Option<&ExactClusterAttribution>,
    coverage_override: Option<&GovernanceCoverage>,
    sort: GovernanceSortOrder,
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
        if exact_attribution.is_none() {
            if let Some(compact_entries) = &snap.exact_compact_metrics {
                for ce in compact_entries {
                    if let Some((_, lmap)) =
                        new_by_metric.get_mut(&(ce.scope_id, ce.metric.clone()))
                    {
                        for l in &ce.labels {
                            if let Some(csk) = &l.created_values {
                                let sk = csk.to_value_sketch();
                                lmap.entry(l.label.clone()).or_default().merge(&sk);
                            }
                        }
                    }
                }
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
    // Independently rank new-series-rate Top-N BEFORE active truncation (W8(a)).
    let mut products_by_rate_idx: Vec<usize> = products
        .iter()
        .enumerate()
        .filter_map(|(idx, p)| (p.1 > 0).then_some(idx))
        .collect();
    products_by_rate_idx.sort_by(|&ia, &ib| {
        let a = &products[ia];
        let b = &products[ib];
        b.1.cmp(&a.1)
            .then_with(|| b.0.cmp(&a.0))
            .then_with(|| a.2.cmp(&b.2))
    });
    let top_products_by_rate: Vec<serde_json::Value> = products_by_rate_idx
        .into_iter()
        .take(limit)
        .map(|idx| products[idx].3.clone())
        .collect();

    products.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let active_top_products: Vec<serde_json::Value> = products
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();
    let top_products = match sort {
        GovernanceSortOrder::Active => active_top_products,
        GovernanceSortOrder::NewSeriesRate => top_products_by_rate.clone(),
    };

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
    let mut tenants_by_rate_idx: Vec<usize> = tenants
        .iter()
        .enumerate()
        .filter_map(|(idx, t)| (t.1 > 0).then_some(idx))
        .collect();
    tenants_by_rate_idx.sort_by(|&ia, &ib| {
        let a = &tenants[ia];
        let b = &tenants[ib];
        b.1.cmp(&a.1)
            .then_with(|| b.0.cmp(&a.0))
            .then_with(|| a.2.cmp(&b.2))
    });
    let top_tenants_by_rate: Vec<serde_json::Value> = tenants_by_rate_idx
        .into_iter()
        .take(limit)
        .map(|idx| tenants[idx].3.clone())
        .collect();

    tenants.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let active_top_tenants: Vec<serde_json::Value> = tenants
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();
    let top_tenants = match sort {
        GovernanceSortOrder::Active => active_top_tenants,
        GovernanceSortOrder::NewSeriesRate => top_tenants_by_rate.clone(),
    };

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
    let mut metrics_by_rate_idx: Vec<usize> = metrics
        .iter()
        .enumerate()
        .filter_map(|(idx, m)| (m.1 > 0).then_some(idx))
        .collect();
    metrics_by_rate_idx.sort_by(|&ia, &ib| {
        let a = &metrics[ia];
        let b = &metrics[ib];
        b.1.cmp(&a.1)
            .then_with(|| b.0.cmp(&a.0))
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.3.cmp(&b.3))
    });
    let top_metrics_by_rate: Vec<serde_json::Value> = metrics_by_rate_idx
        .into_iter()
        .take(limit)
        .map(|idx| metrics[idx].4.clone())
        .collect();

    metrics.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.3.cmp(&b.3))
    });
    let active_top_metrics: Vec<serde_json::Value> = metrics
        .into_iter()
        .take(limit)
        .map(|(_, _, _, _, v)| v)
        .collect();
    let top_metrics = match sort {
        GovernanceSortOrder::Active => active_top_metrics,
        GovernanceSortOrder::NewSeriesRate => top_metrics_by_rate.clone(),
    };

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
    let mut labels_by_rate_idx: Vec<usize> = labels
        .iter()
        .enumerate()
        .filter_map(|(idx, l)| (l.1 > 0).then_some(idx))
        .collect();
    labels_by_rate_idx.sort_by(|&ia, &ib| {
        let a = &labels[ia];
        let b = &labels[ib];
        b.1.cmp(&a.1)
            .then_with(|| b.0.cmp(&a.0))
            .then_with(|| a.2.cmp(&b.2))
    });
    let top_labels_by_rate: Vec<serde_json::Value> = labels_by_rate_idx
        .into_iter()
        .take(limit)
        .map(|idx| labels[idx].3.clone())
        .collect();

    labels.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let active_top_labels: Vec<serde_json::Value> = labels
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();
    let top_labels = match sort {
        GovernanceSortOrder::Active => active_top_labels,
        GovernanceSortOrder::NewSeriesRate => top_labels_by_rate.clone(),
    };

    // 4. Churn Attribution (W8(c) / B1): exact per-series attribution when cross-primary
    // baseline + created tuples are available; equal-split initial distribution for brand-new
    // initial loads. Never uses the biased D-1 heuristic.
    #[derive(Default)]
    struct LabelAttr {
        attributed: u64,
        pure_churn: u64,
        initial_dist: u64,
        co_change_series: u64,
        distinct_override: Option<u64>,
        products: BTreeMap<String, u64>,
        metrics: BTreeMap<String, u64>,
    }
    #[derive(Default)]
    struct ProductLabelAttr {
        attributed: u64,
        pure_churn: u64,
        initial_dist: u64,
        co_change_series: u64,
        distinct_override: Option<u64>,
        metrics: BTreeMap<String, u64>,
    }
    let mut by_label_attr: BTreeMap<String, LabelAttr> = BTreeMap::new();
    let mut by_product_label_attr: BTreeMap<(u32, String), ProductLabelAttr> = BTreeMap::new();
    let mut total_attributed: u64 = 0;
    let mut total_pure_churn_attributed: u64 = 0;
    let mut total_recombination: u64 = 0;
    let mut total_initial_new: u64 = 0;
    let mut total_incomplete_new: u64 = 0;

    if let Some(exact) = exact_attribution {
        for ((sid, metric), metric_attr) in &exact.metrics {
            let product = scope_name(*sid);
            total_pure_churn_attributed += metric_attr.attributed_churn;
            total_recombination += metric_attr.recombination;
            total_initial_new += metric_attr.initial_new;
            total_incomplete_new += metric_attr.incomplete;

            match metric_attr.baseline_kind {
                BaselineKind::Established => {
                    for (lname, &attributed) in &metric_attr.by_label_churn {
                        if attributed == 0 {
                            continue;
                        }
                        total_attributed += attributed;
                        let co = metric_attr
                            .co_change_series_by_label
                            .get(lname)
                            .copied()
                            .unwrap_or(0);
                        let dist = metric_attr.distinct_new_values_by_label.get(lname).copied();
                        let la = by_label_attr.entry(lname.clone()).or_default();
                        la.attributed += attributed;
                        la.pure_churn += attributed;
                        la.co_change_series += co;
                        if let Some(d) = dist {
                            la.distinct_override =
                                Some(la.distinct_override.unwrap_or(0).saturating_add(d));
                        }
                        *la.products.entry(product.clone()).or_default() += attributed;
                        *la.metrics.entry(metric.clone()).or_default() += attributed;

                        let pla = by_product_label_attr
                            .entry((*sid, lname.clone()))
                            .or_default();
                        pla.attributed += attributed;
                        pla.pure_churn += attributed;
                        pla.co_change_series += co;
                        if let Some(d) = dist {
                            pla.distinct_override =
                                Some(pla.distinct_override.unwrap_or(0).saturating_add(d));
                        }
                        *pla.metrics.entry(metric.clone()).or_default() += attributed;
                    }
                }
                BaselineKind::Initial => {
                    for (lname, &share) in &metric_attr.initial_distribution {
                        if share == 0 {
                            continue;
                        }
                        total_attributed += share;
                        let dist = metric_attr.distinct_new_values_by_label.get(lname).copied();
                        let la = by_label_attr.entry(lname.clone()).or_default();
                        la.attributed += share;
                        la.initial_dist += share;
                        if let Some(d) = dist {
                            la.distinct_override =
                                Some(la.distinct_override.unwrap_or(0).saturating_add(d));
                        }
                        *la.products.entry(product.clone()).or_default() += share;
                        *la.metrics.entry(metric.clone()).or_default() += share;

                        let pla = by_product_label_attr
                            .entry((*sid, lname.clone()))
                            .or_default();
                        pla.attributed += share;
                        pla.initial_dist += share;
                        if let Some(d) = dist {
                            pla.distinct_override =
                                Some(pla.distinct_override.unwrap_or(0).saturating_add(d));
                        }
                        *pla.metrics.entry(metric.clone()).or_default() += share;
                    }
                }
                BaselineKind::Incomplete => {
                    // Never run D-1 fallback when baseline is incomplete.
                }
            }
        }
    } else {
        // Initial equal-split distribution (weight 1 per multi-value label, 0 for static labels).
        // Never uses D-1 weighting.
        for ((sid, metric), (m_new, lmap)) in &new_by_metric {
            if *m_new == 0 {
                continue;
            }
            let weights: Vec<(String, u64)> = lmap
                .iter()
                .filter(|(_, sk)| sk.estimate() > 1)
                .map(|(lname, _)| (lname.clone(), 1u64))
                .collect();
            if weights.is_empty() {
                total_initial_new += *m_new;
                continue;
            }
            total_initial_new += *m_new;
            let product = scope_name(*sid);
            for (lname, attributed) in distribute_proportional(*m_new, &weights) {
                if attributed == 0 {
                    continue;
                }
                total_attributed += attributed;
                let la = by_label_attr.entry(lname.clone()).or_default();
                la.attributed += attributed;
                la.initial_dist += attributed;
                *la.products.entry(product.clone()).or_default() += attributed;
                *la.metrics.entry(metric.clone()).or_default() += attributed;

                let pla = by_product_label_attr.entry((*sid, lname)).or_default();
                pla.attributed += attributed;
                pla.initial_dist += attributed;
                *pla.metrics.entry(metric.clone()).or_default() += attributed;
            }
        }
    }

    let top_keys = |map: BTreeMap<String, u64>, max_n: usize| -> Vec<String> {
        let mut items: Vec<(String, u64)> = map.into_iter().collect();
        items.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        items.into_iter().take(max_n).map(|(k, _)| k).collect()
    };

    let share_denom = total_new.max(total_attributed).max(1) as f64;
    let mut pure_churn_by_label: Vec<(u64, u64, String, serde_json::Value)> = Vec::new();
    let mut initial_dist_by_label: Vec<(u64, u64, String, serde_json::Value)> = Vec::new();
    let mut attr_by_label: Vec<(u64, u64, String, serde_json::Value)> = by_label_attr
        .into_iter()
        .map(|(label, la)| {
            let (new_with_lbl, sketch_distinct) = global_label_churn
                .get(&label)
                .map_or((0, 0), |(c, sk)| (*c, sk.estimate()));
            let distinct = la.distinct_override.unwrap_or(sketch_distinct);
            let top_products = top_keys(la.products, 3);
            let top_metrics = top_keys(la.metrics, 3);
            if la.pure_churn > 0 {
                pure_churn_by_label.push((
                    la.pure_churn,
                    distinct,
                    label.clone(),
                    json!({
                        "label": label,
                        "attributed_new_series": la.pure_churn,
                        "attributed_per_sec": round3(la.pure_churn as f64 / window_f),
                        "churn_share_pct": round2((la.pure_churn as f64 / share_denom) * 100.0),
                        "co_change_series": la.co_change_series,
                        "distinct_new_values": distinct,
                        "new_series_with_label": new_with_lbl,
                        "top_products": top_products,
                        "top_metrics": top_metrics,
                    }),
                ));
            }
            if la.initial_dist > 0 {
                initial_dist_by_label.push((
                    la.initial_dist,
                    distinct,
                    label.clone(),
                    json!({
                        "label": label,
                        "initial_new_series": la.initial_dist,
                        "share_pct": round2((la.initial_dist as f64 / share_denom) * 100.0),
                        "distinct_new_values": distinct,
                        "top_products": top_products,
                        "top_metrics": top_metrics,
                    }),
                ));
            }
            (
                la.attributed,
                distinct,
                label.clone(),
                json!({
                    "label": label,
                    "attributed_new_series": la.attributed,
                    "pure_churn_new_series": la.pure_churn,
                    "initial_new_series": la.initial_dist,
                    "co_change_series": la.co_change_series,
                    "attributed_per_sec": round3(la.attributed as f64 / window_f),
                    "churn_share_pct": round2((la.attributed as f64 / share_denom) * 100.0),
                    "distinct_new_values": distinct,
                    "new_series_with_label": new_with_lbl,
                    "top_products": top_products,
                    "top_metrics": top_metrics,
                }),
            )
        })
        .collect();
    attr_by_label.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    pure_churn_by_label.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    initial_dist_by_label.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| b.1.cmp(&a.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    let attr_by_label_json: Vec<serde_json::Value> = attr_by_label
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();
    let pure_churn_by_label_json: Vec<serde_json::Value> = pure_churn_by_label
        .into_iter()
        .take(limit)
        .map(|(_, _, _, v)| v)
        .collect();
    let initial_dist_by_label_json: Vec<serde_json::Value> = initial_dist_by_label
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
                let (new_with_lbl, sketch_distinct) = scope_label_churn
                    .get(&(sid, label.clone()))
                    .map_or((0, 0), |(c, sk)| (*c, sk.estimate()));
                let distinct = pla.distinct_override.unwrap_or(sketch_distinct);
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
                        "pure_churn_new_series": pla.pure_churn,
                        "initial_new_series": pla.initial_dist,
                        "co_change_series": pla.co_change_series,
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
        "pure_churn_attributed_new_series".to_owned(),
        json!(total_pure_churn_attributed),
    );
    totals.insert(
        "recombination_new_series".to_owned(),
        json!(total_recombination),
    );
    totals.insert("initial_new_series".to_owned(), json!(total_initial_new));
    totals.insert(
        "no_baseline_new_series".to_owned(),
        json!(total_initial_new),
    );
    totals.insert(
        "incomplete_new_series".to_owned(),
        json!(total_incomplete_new),
    );
    totals.insert(
        "overflow_active_series".to_owned(),
        json!(overflow_active_total),
    );
    // Tenant-scoped views hide node-global schema table counts and sketch memory footprints.
    if !is_scoped {
        totals.insert("tracked_schemas".to_owned(), json!(tracked_schemas));
        totals.insert("sketch_bytes".to_owned(), json!(sketch_bytes));
    }

    let computed_coverage = coverage_override.cloned().unwrap_or_else(|| {
        let as_of_ms = generated_at_ms;
        let window_ms = (window_secs as i64).saturating_mul(1000);
        let bucket_start_ms = governance_window_start_ms(as_of_ms, window_ms);
        let continuous_since_ms = snapshots.iter().filter_map(|s| s.continuous_since_ms).max();
        let baseline_complete = !partial
            && continuous_since_ms.is_some_and(|c| c <= bucket_start_ms)
            && exact_attribution.is_some();
        let any_missing_node =
            collection.is_some_and(|r| r.failed_nodes > 0 || r.active_only_nodes > 0);
        let all_v2 = exact_attribution.is_some()
            || (!snapshots.is_empty()
                && snapshots
                    .iter()
                    .all(|s| s.accepted_version == Some(GOVERNANCE_RPC_PROTOCOL_V2)));
        // Preserve unit-test semantics when continuous_since_ms is omitted on synthetic snapshots.
        let effective_cont = continuous_since_ms.or(Some(bucket_start_ms));
        build_governance_coverage(
            window_secs,
            as_of_ms,
            effective_cont,
            partial,
            any_missing_node,
            all_v2,
            baseline_complete,
        )
    });

    let mut data = serde_json::Map::new();
    data.insert("enabled".to_owned(), json!(enabled));
    data.insert("window_seconds".to_owned(), json!(window_secs));
    data.insert("sort".to_owned(), json!(sort.as_str()));
    data.insert("generated_at_ms".to_owned(), json!(generated_at_ms));
    data.insert("partial".to_owned(), json!(partial));
    data.insert("coverage".to_owned(), json!(computed_coverage));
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
    data.insert("top_tenants_by_rate".to_owned(), json!(top_tenants_by_rate));
    data.insert(
        "top_products_by_rate".to_owned(),
        json!(top_products_by_rate),
    );
    data.insert("top_metrics_by_rate".to_owned(), json!(top_metrics_by_rate));
    data.insert("top_labels_by_rate".to_owned(), json!(top_labels_by_rate));
    data.insert(
        "churn_attribution".to_owned(),
        json!({
            "by_label": attr_by_label_json,
            "pure_churn_by_label": pure_churn_by_label_json,
            "initial_distribution": initial_dist_by_label_json,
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
        assert_eq!(
            gov.quota_rejections, 0,
            "explaining a 429 must not count it"
        );
        assert!(msg.contains("active_series"), "{msg}");
        assert!(msg.contains("max_active_series=100"), "{msg}");
        assert!(msg.contains("product \"acme:payments\""), "{msg}");
        assert!(msg.contains("top_metrics=[] (confirmed=0)"), "{msg}");
        assert!(
            msg.contains("rejected_batch_metrics=[payments_total(10)]"),
            "{msg}"
        );
        assert!(
            msg.contains("rejected_batch_changing_labels=[pod(10 vals)]"),
            "{msg}"
        );
        assert!(
            !msg.contains("% churn"),
            "cold-start rejected batch must never fabricate churn %: {msg}"
        );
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
            classify_peer_governance_error(&io::Error::new(io::ErrorKind::InvalidData, "bad json")),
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
            mixed
                .failure_counts
                .get(&PeerGovernanceFailureKind::Disabled),
            Some(&1)
        );
        assert_eq!(
            mixed
                .failure_counts
                .get(&PeerGovernanceFailureKind::Timeout),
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
            let snap = gov.snapshot(
                1_766_168_000_000,
                900_000,
                &active,
                Some(&BTreeSet::from([tenant_b])),
            );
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
            let mut pairs: Vec<(String, String)> =
                vec![("__name__".to_owned(), "wide_metric".to_owned())];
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
        let snap2 = gov.snapshot(
            now_ms,
            900_000,
            &FastHashMap::new(),
            Some(&BTreeSet::from([scope2])),
        );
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

    #[test]
    fn w8_b1_initial_multi_dimension_load_must_not_use_d_minus_1_weighting() {
        let mut gov = GovernanceState::new(true);
        let scope = ScopeId(50);
        let now_ms = 1_766_168_000_000i64;
        // 2 pods x 12 le buckets x 5 paths = 120 brand-new series (initial load, no prior baseline).
        // Under the broken D-1 heuristic, le gets weight 11 (82/120), path gets 4 (30/120),
        // and pod gets 1 (8/120). Equal initial distribution must split 120 evenly: 40/40/40.
        for p in 0..2usize {
            let pod = format!("pod-{p}");
            for l in 0..12usize {
                let le = format!("0.{l:02}");
                for pa in 0..5usize {
                    let path = format!("/api/v{pa}");
                    let packed = pack(&[
                        ("__name__", "http_duration_bucket"),
                        ("env", "prod"),
                        ("le", &le),
                        ("path", &path),
                        ("pod", &pod),
                    ]);
                    let sid = gov.registry.intern_from_packed(scope, &packed);
                    gov.registry.add_active(scope, sid, 1);
                    gov.churn
                        .record_new_series_packed(&mut gov.registry, now_ms, scope, &packed);
                }
            }
        }
        let active = FastHashMap::from([(scope, 120u64)]);
        let snap = gov.snapshot(now_ms, 900_000, &active, None);
        let names = BTreeMap::from([(scope.0, "acme:web".to_owned())]);
        let report = aggregate_cluster_governance(
            &[snap],
            &names,
            &CardinalityConfig::default(),
            QuotaLimits::default(),
            10,
            900,
            false,
        );
        let by_label = report["data"]["churn_attribution"]["by_label"]
            .as_array()
            .unwrap();
        let mut votes = BTreeMap::new();
        for row in by_label {
            votes.insert(
                row["label"].as_str().unwrap().to_owned(),
                row["attributed_new_series"].as_u64().unwrap(),
            );
        }
        assert_eq!(votes.get("env"), None, "static env must get 0: {votes:?}");
        assert_eq!(
            votes.get("pod"),
            Some(&40),
            "D-1 skew must be removed (expected equal initial split 40/40/40): {votes:?}"
        );
        assert_eq!(votes.get("le"), Some(&40), "{votes:?}");
        assert_eq!(votes.get("path"), Some(&40), "{votes:?}");
    }

    #[test]
    fn w8_b1_all_ground_truth_counterexamples_exact_attribution() {
        let mk = |scope_id: u32, metric: &str, pairs: &[(&str, &str)]| -> SeriesLabelTuple {
            let mut labels: Vec<(String, Vec<u8>)> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.as_bytes().to_vec()))
                .collect();
            labels.sort_by(|a, b| a.0.cmp(&b.0));
            SeriesLabelTuple {
                scope_id,
                metric: metric.to_owned(),
                labels,
            }
        };

        // 1. Single Pod replacement: 12 le x 5 path = 60 -> pod 60/60, le 0, path 0, env 0.
        let mut base = MetricBaselineSummary::default();
        for l in 0..12 {
            let le = format!("0.{l:02}");
            for p in 0..5 {
                let path = format!("/p{p}");
                let s = mk(
                    2,
                    "http_dur",
                    &[
                        ("env", "prod"),
                        ("le", &le),
                        ("path", &path),
                        ("pod", "pod-old"),
                    ],
                );
                base.add_series_labels(&s.labels);
            }
        }
        let mut new_1pod = Vec::new();
        for l in 0..12 {
            let le = format!("0.{l:02}");
            for p in 0..5 {
                let path = format!("/p{p}");
                new_1pod.push(mk(
                    2,
                    "http_dur",
                    &[
                        ("env", "prod"),
                        ("le", &le),
                        ("path", &path),
                        ("pod", "pod-new-1"),
                    ],
                ));
            }
        }
        let attr1 = attribute_metric_exact(Some(&base), true, &new_1pod);
        assert_eq!(attr1.baseline_kind, BaselineKind::Established);
        assert_eq!(attr1.attributed_churn, 60);
        assert_eq!(attr1.recombination, 0);
        assert_eq!(attr1.by_label_churn.get("pod"), Some(&60));
        assert_eq!(attr1.by_label_churn.get("le"), None);
        assert_eq!(attr1.by_label_churn.get("path"), None);
        assert_eq!(attr1.by_label_churn.get("env"), None);

        // 2. Three Pods replacement: 180/180; 100 Pods x 12 le: 1200/1200.
        let mut new_3pods = Vec::new();
        for k in 0..3 {
            let pod = format!("pod-new-{k}");
            for l in 0..12 {
                let le = format!("0.{l:02}");
                for p in 0..5 {
                    let path = format!("/p{p}");
                    new_3pods.push(mk(
                        2,
                        "http_dur",
                        &[("env", "prod"), ("le", &le), ("path", &path), ("pod", &pod)],
                    ));
                }
            }
        }
        // Shuffled order must give identical exact result.
        new_3pods.reverse();
        let attr3 = attribute_metric_exact(Some(&base), true, &new_3pods);
        assert_eq!(attr3.by_label_churn.get("pod"), Some(&180));
        assert_eq!(attr3.by_label_churn.len(), 1);

        let mut new_100pods = Vec::new();
        for k in 0..100 {
            let pod = format!("pod-batch-{k:03}");
            for l in 0..12 {
                let le = format!("0.{l:02}");
                new_100pods.push(mk(
                    2,
                    "http_dur",
                    &[("env", "prod"), ("le", &le), ("path", "/p0"), ("pod", &pod)],
                ));
            }
        }
        let attr100 = attribute_metric_exact(Some(&base), true, &new_100pods);
        assert_eq!(attr100.by_label_churn.get("pod"), Some(&1200));
        assert_eq!(attr100.by_label_churn.len(), 1);

        // 3. Multi-core host: 2 hosts x 64 cpu x 8 mode = 1024 -> instance 1024/1024, cpu=0, mode=0, env=0.
        let mut cpu_base = MetricBaselineSummary::default();
        for h in 0..2 {
            let inst = format!("host-old-{h}:9100");
            for c in 0..64 {
                let cpu = c.to_string();
                for m in 0..8 {
                    let mode = format!("m{m}");
                    let s = mk(
                        2,
                        "node_cpu",
                        &[
                            ("cpu", &cpu),
                            ("env", "prod"),
                            ("instance", &inst),
                            ("mode", &mode),
                        ],
                    );
                    cpu_base.add_series_labels(&s.labels);
                }
            }
        }
        let mut cpu_new = Vec::new();
        for h in 0..2 {
            let inst = format!("host-new-{h}:9100");
            for c in 0..64 {
                let cpu = c.to_string();
                for m in 0..8 {
                    let mode = format!("m{m}");
                    cpu_new.push(mk(
                        2,
                        "node_cpu",
                        &[
                            ("cpu", &cpu),
                            ("env", "prod"),
                            ("instance", &inst),
                            ("mode", &mode),
                        ],
                    ));
                }
            }
        }
        let attr_cpu = attribute_metric_exact(Some(&cpu_base), true, &cpu_new);
        assert_eq!(attr_cpu.by_label_churn.get("instance"), Some(&1024));
        assert_eq!(attr_cpu.by_label_churn.len(), 1);

        // 4. Changing label at positions 25, 30, 65, and 510 (last legal slot under 512 contract cap).
        for pos in [25usize, 30, 65, 510] {
            let target_key = format!("k_{pos:03}");
            let mut wide_base = MetricBaselineSummary::default();
            let base_labels: Vec<(String, Vec<u8>)> = (0..511)
                .map(|i| (format!("k_{i:03}"), b"old".to_vec()))
                .collect();
            wide_base.add_series_labels(&base_labels);

            let new_wide: Vec<SeriesLabelTuple> = (0..100)
                .map(|run| {
                    let labels: Vec<(String, Vec<u8>)> = (0..511)
                        .map(|i| {
                            let v = if i == pos {
                                format!("new-{run}").into_bytes()
                            } else {
                                b"old".to_vec()
                            };
                            (format!("k_{i:03}"), v)
                        })
                        .collect();
                    SeriesLabelTuple {
                        scope_id: 2,
                        metric: "wide".to_owned(),
                        labels,
                    }
                })
                .collect();
            let attr_w = attribute_metric_exact(Some(&wide_base), true, &new_wide);
            assert_eq!(
                attr_w.by_label_churn.get(&target_key),
                Some(&100),
                "pos {pos} must get 100/100"
            );
            assert_eq!(attr_w.by_label_churn.len(), 1);
        }

        // 5. Cross-primary baseline union: Primary A has old le/path, Primary B has new Pod.
        let mut primary_a_base = MetricBaselineSummary::default();
        let mut primary_b_base = MetricBaselineSummary::default();
        for l in 0..12 {
            let le = format!("0.{l:02}");
            for p in 0..5 {
                let path = format!("/p{p}");
                let s = mk(
                    2,
                    "http_dur",
                    &[
                        ("env", "prod"),
                        ("le", &le),
                        ("path", &path),
                        ("pod", "pod-on-primary-a"),
                    ],
                );
                primary_a_base.add_series_labels(&s.labels);
            }
        }
        // Merge across primaries BEFORE computing N \ B.
        primary_b_base.merge(&primary_a_base);
        let attr_cross = attribute_metric_exact(Some(&primary_b_base), true, &new_1pod);
        assert_eq!(attr_cross.by_label_churn.get("pod"), Some(&60));
        assert_eq!(attr_cross.by_label_churn.len(), 1);

        // 6. Recombination of existing values: 99 recombinations + 1 new Pod -> pod=1, recomb=99.
        let mut rec_base = MetricBaselineSummary::default();
        for i in 0..10 {
            let a = format!("a{i}");
            let b = format!("b{i}");
            rec_base.add_series_labels(&mk(2, "m", &[("a", &a), ("b", &b), ("pod", "p0")]).labels);
        }
        let mut rec_new = Vec::new();
        for i in 0..99 {
            let a = format!("a{}", i % 10);
            let b = format!("b{}", (i + 3) % 10);
            rec_new.push(mk(2, "m", &[("a", &a), ("b", &b), ("pod", "p0")]));
        }
        rec_new.push(mk(2, "m", &[("a", "a0"), ("b", "b0"), ("pod", "p-new")]));
        let attr_rec = attribute_metric_exact(Some(&rec_base), true, &rec_new);
        assert_eq!(attr_rec.recombination, 99);
        assert_eq!(attr_rec.attributed_churn, 1);
        assert_eq!(attr_rec.by_label_churn.get("pod"), Some(&1));
        assert_eq!(attr_rec.by_label_churn.len(), 1);

        // 7. Co-changing two labels (600 series) -> 300 each + co_change_series=600.
        let mut co_base = MetricBaselineSummary::default();
        co_base.add_series_labels(
            &mk(
                2,
                "co",
                &[("env", "prod"), ("instance", "i0"), ("pod", "p0")],
            )
            .labels,
        );
        let co_new: Vec<_> = (0..600)
            .map(|i| {
                let p = format!("p-new-{i}");
                let inst = format!("i-new-{i}");
                mk(
                    2,
                    "co",
                    &[("env", "prod"), ("instance", &inst), ("pod", &p)],
                )
            })
            .collect();
        let attr_co = attribute_metric_exact(Some(&co_base), true, &co_new);
        assert_eq!(attr_co.by_label_churn.get("pod"), Some(&300));
        assert_eq!(attr_co.by_label_churn.get("instance"), Some(&300));
        assert_eq!(attr_co.co_change_series_by_label.get("pod"), Some(&600));
        assert_eq!(
            attr_co.co_change_series_by_label.get("instance"),
            Some(&600)
        );
        assert_eq!(attr_co.by_label_churn.get("env"), None);

        // 8. Label deletion (ABSENT) vs explicit empty string "" + exact byte comparison.
        let mut abs_base = MetricBaselineSummary::default();
        abs_base.add_series_labels(&mk(2, "del", &[("env", "prod"), ("pod", "p0")]).labels);
        let del_new = vec![
            mk(2, "del", &[("env", "prod")]), // pod omitted (ABSENT)
            mk(2, "del", &[("env", "prod"), ("pod", "")]), // explicit empty value ""
        ];
        let attr_abs = attribute_metric_exact(Some(&abs_base), true, &del_new);
        assert_eq!(attr_abs.by_label_churn.get("pod"), Some(&2));
        assert_eq!(attr_abs.distinct_new_values_by_label.get("pod"), Some(&2));

        // 9. Missing / incomplete baseline MUST NOT fall back to D-1 and MUST preserve total_new.
        let attr_inc = attribute_metric_exact(None, false, &new_1pod);
        assert_eq!(attr_inc.baseline_kind, BaselineKind::Incomplete);
        assert_eq!(attr_inc.total_new, 60);
        assert_eq!(attr_inc.incomplete, 60);
        assert_eq!(attr_inc.attributed_churn, 0);
        assert!(attr_inc.by_label_churn.is_empty());
        assert!(attr_inc.initial_distribution.is_empty());
    }

    #[test]
    fn w8_s4_aggregate_emits_coverage_metadata_and_clamps_ratio() {
        let now_ms = 1_766_167_982_000i64; // exactly 2 seconds into minute bucket 1_766_167_980_000
        let snap = NodeGovernanceSnapshot {
            enabled: true,
            wall_ms: now_ms,
            ..Default::default()
        };
        let report = aggregate_cluster_governance(
            &[snap],
            &BTreeMap::new(),
            &CardinalityConfig::default(),
            QuotaLimits::default(),
            10,
            60,
            false,
        );
        let cov = report["data"]["coverage"]
            .as_object()
            .expect("S4 coverage object must be emitted");
        assert_eq!(cov["requested_window_seconds"], 60);
        assert!(cov.contains_key("bucket_start_ms"));
        assert!(cov.contains_key("effective_start_ms"));
        assert!(cov.contains_key("as_of_ms"));
        assert!(cov.contains_key("covered_seconds"));
        assert!(cov.contains_key("coverage_ratio"));
        assert!(cov.contains_key("window_complete"));
        assert!(cov.contains_key("baseline_complete"));
        // 2 seconds into a 60-second minute bucket must NOT claim 100% coverage!
        assert_eq!(cov["covered_seconds"], 2);
        assert_eq!(cov["window_complete"], false);
    }

    #[test]
    fn w8_rpc34_v2_pagination_respects_byte_budget_cursor_auth_and_v1_negotiation() {
        // 1. Legacy v1 request deserializes cleanly without v2 fields.
        let v1_json = r#"{"window_ms":900000,"scopes":[2,3]}"#;
        let v1_req: CardinalityStatusRpcRequest = serde_json::from_str(v1_json).unwrap();
        assert_eq!(v1_req.window_ms, 900_000);
        assert_eq!(v1_req.protocol_version, None);
        assert_eq!(v1_req.cursor, None);

        // 2. Oversized payload slices cleanly across multiple pages under strict byte budget.
        let mut baselines = BTreeMap::new();
        let mut big_base = MetricBaselineSummary::default();
        for i in 0..400usize {
            let pod = format!("pod-very-long-name-{i:04}");
            big_base.add_series_labels(&[
                ("env".to_owned(), b"prod".to_vec()),
                ("pod".to_owned(), pod.into_bytes()),
            ]);
        }
        baselines.insert((2, "http_requests_total".to_owned()), big_base);

        let mut created = Vec::new();
        for i in 0..100usize {
            created.push(SeriesLabelTuple {
                scope_id: 2,
                metric: "http_requests_total".to_owned(),
                labels: vec![
                    ("env".to_owned(), b"prod".to_vec()),
                    ("pod".to_owned(), format!("pod-new-{i:04}").into_bytes()),
                ],
            });
        }

        let scope_hash = compute_scope_filter_hash(Some(&[2]));
        let cut_ms = 1_766_168_400_000i64;
        let cont_since = cut_ms - 1_200_000;
        let expires_at = cut_ms + GOVERNANCE_SNAPSHOT_TTL_MS;
        let page_budget = 8 * 1024usize; // strict 8 KiB budget to force multi-page split
        let pages = slice_governance_v2_pages(
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                active_by_scope_total: BTreeMap::from([(2, 500)]),
                ..Default::default()
            },
            baselines.clone(),
            created,
            Vec::new(),
            cut_ms,
            cont_since,
            77,
            scope_hash,
            900_000,
            expires_at,
            Some(page_budget),
        )
        .expect("slicing must succeed");
        assert!(
            pages.len() >= 3,
            "expected multi-page split under 8 KiB budget, got {}",
            pages.len()
        );
        for (idx, p) in pages.iter().enumerate() {
            assert_eq!(p.accepted_version, Some(GOVERNANCE_RPC_PROTOCOL_V2));
            let wire_len = serde_json::to_vec(p).unwrap().len();
            assert!(
                wire_len <= page_budget,
                "page {idx} serialized len {wire_len} exceeded budget {page_budget}"
            );
            if idx + 1 < pages.len() {
                assert_eq!(p.next_cursor.as_ref().unwrap().page_index, idx + 1);
            } else {
                assert!(p.next_cursor.is_none());
            }
        }

        // 3. Reassembling split baseline chunks preserves exact baseline_series_count (no double count!).
        let mut reassembled = MetricBaselineSummary::default();
        for p in &pages {
            if let Some(entries) = &p.exact_baseline_page {
                for e in entries {
                    reassembled.merge(&e.summary);
                }
            }
        }
        assert_eq!(reassembled.baseline_series_count, 400);
        assert_eq!(
            reassembled.label_values.get("pod").unwrap().values.len(),
            400
        );

        // 4. Cursor cache rejects unauthorized scope hash and expired timestamps.
        let mut cache = GovernanceSnapshotCache::default();
        cache.insert(
            77,
            scope_hash,
            900_000,
            cut_ms,
            expires_at,
            pages.clone(),
            baselines.clone(),
            cut_ms,
        );
        let cur1 = pages[0].next_cursor.clone().unwrap();
        let wrong_scope_hash = compute_scope_filter_hash(Some(&[3]));
        assert!(
            cache
                .get_page(&cur1, wrong_scope_hash, 900_000, Some(cut_ms), cut_ms + 100)
                .is_err(),
            "unauthorized cursor with wrong scope hash must be rejected"
        );
        assert!(
            cache
                .get_page(&cur1, scope_hash, 900_000, Some(cut_ms), expires_at + 1)
                .is_err(),
            "expired cursor must be rejected"
        );

        // 5. Batch baseline existence elimination returns exact boolean hits.
        let hits = evaluate_baseline_queries(
            &baselines,
            &[BaselineValueQuery {
                scope_id: 2,
                metric: "http_requests_total".to_owned(),
                label: "pod".to_owned(),
                values: vec![
                    b"pod-very-long-name-0005".to_vec(),
                    b"pod-brand-new".to_vec(),
                ],
            }],
        );
        assert_eq!(hits, vec![vec![true, false]]);
    }

    #[test]
    fn w8_a_independent_rate_top_n_before_truncation_all_four_dims() {
        // 15 legacy tenants (48..62 active, 0 new) + 3 hot products (red:checkout 7 new,
        // red:edge 10 new, blue:private 3 new). At limit=15 and limit=1, active top_* stays
        // backwards-compatible while top_*_by_rate must independently return the highest-rate
        // sources BEFORE truncation across all 4 dimensions.
        let mut active_schemas = Vec::new();
        let mut active_by_scope_total = BTreeMap::new();
        let mut scope_names = BTreeMap::new();
        let mut churn_scopes = Vec::new();

        for i in 0u32..15 {
            let sid = 10 + i;
            let cnt = 48 + u64::from(i);
            scope_names.insert(sid, format!("old{i:02}:legacy"));
            active_by_scope_total.insert(sid, cnt);
            active_schemas.push(ActiveSchemaSnapshot {
                scope_id: sid,
                metric: format!("legacy_gauge_{i:02}"),
                labels: vec![format!("legacy{i:02}")],
                active_series: cnt,
            });
        }

        // Hot new sources with far lower active counts than the 15 legacy tenants.
        scope_names.insert(100, "red:checkout".to_owned());
        scope_names.insert(101, "red:edge".to_owned());
        scope_names.insert(102, "blue:private".to_owned());
        active_by_scope_total.insert(100, 22);
        active_by_scope_total.insert(101, 12);
        active_by_scope_total.insert(102, 9);
        active_schemas.push(ActiveSchemaSnapshot {
            scope_id: 100,
            metric: "hits".to_owned(),
            labels: vec!["env".to_owned(), "pod".to_owned(), "instance".to_owned()],
            active_series: 22,
        });
        active_schemas.push(ActiveSchemaSnapshot {
            scope_id: 101,
            metric: "hits".to_owned(),
            labels: vec!["env".to_owned(), "instance".to_owned()],
            active_series: 12,
        });
        active_schemas.push(ActiveSchemaSnapshot {
            scope_id: 102,
            metric: "private_metric".to_owned(),
            labels: vec!["env".to_owned(), "secretkey".to_owned()],
            active_series: 9,
        });

        let mut env_sk_10 = ValueSketch::default();
        env_sk_10.insert_bytes(b"steady");
        let mut inst_sk_10 = ValueSketch::default();
        for i in 0..10 {
            inst_sk_10.insert_bytes(format!("new{i}").as_bytes());
        }
        let mut pod_sk_7 = ValueSketch::default();
        for i in 0..7 {
            pod_sk_7.insert_bytes(format!("r{i}").as_bytes());
        }
        let mut sec_sk_3 = ValueSketch::default();
        for i in 0..3 {
            sec_sk_3.insert_bytes(format!("s{i}").as_bytes());
        }
        churn_scopes.push(ScopeChurnSnapshot {
            scope_id: 100,
            new_series: 7,
            overflow_new_series: 0,
            metrics: vec![MetricChurnSnapshot {
                metric: "hits".to_owned(),
                new_series: 7,
                label_values: BTreeMap::from([
                    ("env".to_owned(), env_sk_10.clone()),
                    ("pod".to_owned(), pod_sk_7.clone()),
                ]),
            }],
            labels: vec![
                LabelChurnSnapshot {
                    label: "env".to_owned(),
                    new_series: 7,
                    values: env_sk_10.clone(),
                },
                LabelChurnSnapshot {
                    label: "pod".to_owned(),
                    new_series: 7,
                    values: pod_sk_7,
                },
            ],
        });
        churn_scopes.push(ScopeChurnSnapshot {
            scope_id: 101,
            new_series: 10,
            overflow_new_series: 0,
            metrics: vec![MetricChurnSnapshot {
                metric: "hits".to_owned(),
                new_series: 10,
                label_values: BTreeMap::from([
                    ("env".to_owned(), env_sk_10.clone()),
                    ("instance".to_owned(), inst_sk_10.clone()),
                ]),
            }],
            labels: vec![
                LabelChurnSnapshot {
                    label: "env".to_owned(),
                    new_series: 10,
                    values: env_sk_10.clone(),
                },
                LabelChurnSnapshot {
                    label: "instance".to_owned(),
                    new_series: 10,
                    values: inst_sk_10,
                },
            ],
        });
        churn_scopes.push(ScopeChurnSnapshot {
            scope_id: 102,
            new_series: 3,
            overflow_new_series: 0,
            metrics: vec![MetricChurnSnapshot {
                metric: "private_metric".to_owned(),
                new_series: 3,
                label_values: BTreeMap::from([
                    ("env".to_owned(), env_sk_10.clone()),
                    ("secretkey".to_owned(), sec_sk_3.clone()),
                ]),
            }],
            labels: vec![
                LabelChurnSnapshot {
                    label: "env".to_owned(),
                    new_series: 3,
                    values: env_sk_10,
                },
                LabelChurnSnapshot {
                    label: "secretkey".to_owned(),
                    new_series: 3,
                    values: sec_sk_3,
                },
            ],
        });

        let snap = NodeGovernanceSnapshot {
            enabled: true,
            wall_ms: 1_766_168_400_000,
            active_by_scope_total,
            active_schemas,
            churn_scopes,
            ..Default::default()
        };
        let report15 = aggregate_cluster_governance(
            &[snap.clone()],
            &scope_names,
            &CardinalityConfig::default(),
            QuotaLimits::default(),
            15,
            300,
            false,
        );
        let data15 = &report15["data"];
        // Active Top-15 stays backwards compatible (all 15 legacy tenants, 0 new).
        assert_eq!(data15["top_tenants"].as_array().unwrap().len(), 15);
        assert_eq!(
            data15["top_tenants"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["new_series"].as_u64().unwrap())
                .sum::<u64>(),
            0
        );
        // Independent rate Top-15 computed BEFORE truncation finds red (17), red:edge (10), hits (10), env (20).
        let rate_tenants = data15["top_tenants_by_rate"]
            .as_array()
            .expect("top_tenants_by_rate must exist");
        assert_eq!(rate_tenants[0]["tenant"], "red");
        assert_eq!(rate_tenants[0]["new_series"], 17);
        assert_eq!(rate_tenants[1]["tenant"], "blue");
        assert_eq!(rate_tenants[1]["new_series"], 3);

        let rate_products = data15["top_products_by_rate"]
            .as_array()
            .expect("top_products_by_rate must exist");
        assert_eq!(rate_products[0]["product"], "red:edge");
        assert_eq!(rate_products[0]["new_series"], 10);
        assert_eq!(rate_products[1]["product"], "red:checkout");
        assert_eq!(rate_products[1]["new_series"], 7);
        assert_eq!(rate_products[2]["product"], "blue:private");
        assert_eq!(rate_products[2]["new_series"], 3);

        let rate_metrics = data15["top_metrics_by_rate"]
            .as_array()
            .expect("top_metrics_by_rate must exist");
        assert_eq!(rate_metrics[0]["product"], "red:edge");
        assert_eq!(rate_metrics[0]["metric"], "hits");
        assert_eq!(rate_metrics[0]["new_series"], 10);

        let rate_labels = data15["top_labels_by_rate"]
            .as_array()
            .expect("top_labels_by_rate must exist");
        assert_eq!(rate_labels[0]["label"], "env");
        assert_eq!(rate_labels[0]["new_series"], 20);
        assert_eq!(rate_labels[1]["label"], "instance");
        assert_eq!(rate_labels[1]["new_series"], 10);

        // Minimal limit=1 case: Top-1 rate still surfaces the true #1 in all 4 dims!
        let report1 = aggregate_cluster_governance(
            &[snap],
            &scope_names,
            &CardinalityConfig::default(),
            QuotaLimits::default(),
            1,
            60,
            false,
        );
        let data1 = &report1["data"];
        assert_eq!(data1["top_tenants_by_rate"][0]["tenant"], "red");
        assert_eq!(data1["top_products_by_rate"][0]["product"], "red:edge");
        assert_eq!(data1["top_metrics_by_rate"][0]["metric"], "hits");
        assert_eq!(data1["top_labels_by_rate"][0]["label"], "env");
    }

    #[test]
    fn w8_b_429_uses_confirmed_contributions_only_and_swaps_83_33_vs_16_67() {
        let now_ms = 1_766_168_000_000i64;
        for (pay_n, task_n, first_lbl, second_lbl, first_m, second_m) in [
            (10usize, 2usize, "pod", "instance", "pay", "task"),
            (2usize, 10usize, "instance", "pod", "task", "pay"),
        ] {
            let mut gov = GovernanceState::new(true);
            let scope = ScopeId(42);
            for i in 0..pay_n {
                let p = pack(&[
                    ("__name__", "pay"),
                    ("pod", &i.to_string()),
                    ("env", "prod"),
                ]);
                let sid = gov.registry.intern_from_packed(scope, &p);
                gov.registry.add_active(scope, sid, 1);
                gov.churn
                    .record_new_series_packed(&mut gov.registry, now_ms, scope, &p);
            }
            for i in 0..task_n {
                let p = pack(&[
                    ("__name__", "task"),
                    ("instance", &i.to_string()),
                    ("env", "prod"),
                ]);
                let sid = gov.registry.intern_from_packed(scope, &p);
                gov.registry.add_active(scope, sid, 1);
                gov.churn
                    .record_new_series_packed(&mut gov.registry, now_ms, scope, &p);
            }
            let rejected = pack(&[
                ("__name__", "pay"),
                ("pod", &pay_n.to_string()),
                ("env", "prod"),
            ]);
            let msg = gov.explain_quota_exceeded(
                scope,
                "q:check",
                None,
                QuotaDimension::ActiveSeries,
                12,
                13,
                QuotaLimits {
                    max_active_series: 12,
                    ..QuotaLimits::default()
                },
                None,
                &[rejected.as_slice()],
                now_ms,
            );
            // Must NOT mix the rejected 13th write into confirmed metrics or labels!
            assert!(
                msg.contains(&format!("top_metrics=[{first_m}(10), {second_m}(2)]")),
                "confirmed top_metrics must not include rejected batch: {msg}"
            );
            assert!(
                !msg.contains("50.0%"),
                "must never fabricate equal 50.0% shares: {msg}"
            );
            assert!(
                !msg.contains("env("),
                "constant env must never appear: {msg}"
            );
            assert!(
                msg.contains(&format!("{first_lbl}(10 vals, 10/12 = 83.33%")),
                "expected {first_lbl} at 83.33%: {msg}"
            );
            assert!(
                msg.contains(&format!("{second_lbl}(2 vals, 2/12 = 16.67%")),
                "expected {second_lbl} at 16.67%: {msg}"
            );
            let pos_first = msg.find(&format!("{first_lbl}(")).unwrap();
            let pos_second = msg.find(&format!("{second_lbl}(")).unwrap();
            assert!(
                pos_first < pos_second,
                "higher contributor {first_lbl} must precede {second_lbl}: {msg}"
            );
        }
    }

    #[test]
    fn w8_coverage_distinguishes_open_minute_from_real_gaps_and_84s_complete() {
        let cut_ms = 1_766_168_430_000i64; // exact :30s into minute 1_766_168_400_000
        let mature_since = cut_ms - 7_200_000; // running 2 hours continuously
        let fresh_since = cut_ms - 90_000; // started 90s ago (real history gap for 5m/15m/60m)

        let v2_snap =
            |cont_since: i64, incomplete_scopes: Option<Vec<u32>>| NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
                cut_ms: Some(cut_ms),
                continuous_since_ms: Some(cont_since),
                exact_incomplete_scopes: incomplete_scopes,
                ..Default::default()
            };
        let clean_report = GovernanceCollectionReport::default();

        // 1. 84s window at :30s past minute with mature history: 90s >= 84s -> complete!
        let (_, cov84) = build_cluster_exact_attribution_and_coverage(
            &[v2_snap(mature_since, None)],
            &clean_report,
            84,
            cut_ms,
        );
        let j84 = serde_json::to_value(&cov84).unwrap();
        assert_eq!(j84["window_complete"], true);
        assert_eq!(j84["baseline_complete"], true);
        assert_eq!(j84["history_complete"], true);
        assert_eq!(j84["current_minute_in_progress"], false);
        assert_eq!(j84["coverage_status"], "complete");

        // 2. Whole-minute 5m/15m/60m on mature cluster: window_complete stays false (NOT forced!),
        //    but history_complete=true, current_minute_in_progress=true, status="current_minute_in_progress".
        for win in [300u64, 900, 3600] {
            let (_, cov) = build_cluster_exact_attribution_and_coverage(
                &[v2_snap(mature_since, None)],
                &clean_report,
                win,
                cut_ms,
            );
            let j = serde_json::to_value(&cov).unwrap();
            assert_eq!(
                j["window_complete"], false,
                "win={win}: must not force complete"
            );
            assert_eq!(j["baseline_complete"], true, "win={win}");
            assert_eq!(j["history_complete"], true, "win={win}");
            assert_eq!(j["current_minute_in_progress"], true, "win={win}");
            assert_eq!(
                j["coverage_status"], "current_minute_in_progress",
                "win={win}"
            );
        }

        // 3. Real startup/restart gap: continuous_since_ms > bucket_start_ms -> history_gap!
        let (_, cov_gap) = build_cluster_exact_attribution_and_coverage(
            &[v2_snap(fresh_since, None)],
            &clean_report,
            300,
            cut_ms,
        );
        let j_gap = serde_json::to_value(&cov_gap).unwrap();
        assert_eq!(j_gap["window_complete"], false);
        assert_eq!(j_gap["baseline_complete"], false);
        assert_eq!(j_gap["history_complete"], false);
        assert_eq!(j_gap["current_minute_in_progress"], false);
        assert_eq!(j_gap["coverage_status"], "history_gap");

        // 4. Real baseline incomplete (page-budget overflow): history_complete=true, baseline_complete=false!
        let (_, cov_base) = build_cluster_exact_attribution_and_coverage(
            &[v2_snap(mature_since, Some(vec![2]))],
            &clean_report,
            300,
            cut_ms,
        );
        let j_base = serde_json::to_value(&cov_base).unwrap();
        assert_eq!(j_base["history_complete"], true);
        assert_eq!(j_base["baseline_complete"], false);
        assert_eq!(j_base["coverage_status"], "baseline_incomplete");

        // 5. Partial node failure: partial_nodes!
        let partial_report = GovernanceCollectionReport {
            partial: true,
            failed_nodes: 1,
            ..Default::default()
        };
        let (_, cov_part) = build_cluster_exact_attribution_and_coverage(
            &[v2_snap(mature_since, None)],
            &partial_report,
            300,
            cut_ms,
        );
        let j_part = serde_json::to_value(&cov_part).unwrap();
        assert_eq!(j_part["history_complete"], false);
        assert_eq!(j_part["baseline_complete"], false);
        assert_eq!(j_part["coverage_status"], "partial_nodes");
    }

    #[test]
    fn w8_b_429_single_metric_skew_onlypod_must_not_equal_split_and_declares_local_scope() {
        // Reproduces exact `skew.py` `q:onlypod` counterexample:
        // Minute 0 baseline: traffic{pod=p0,instance=i0,env=fixed} and {pod=p1,instance=i1,env=fixed}.
        // Minute 1 rotate:   traffic{pod=newp0,instance=i0,env=fixed} and {pod=newp1,instance=i1,env=fixed}.
        // Minute 15 reject:  baseline slid out of 15m window; ONLY `pod` actually changed,
        //                    while `instance` reused `{i0, i1}` from baseline.
        // Without exact baseline-relative attribution, 429 must NEVER equal-split `instance` 50/50
        // as confirmed truth, and must explicitly declare `attribution_scope=local_node(`.
        let mut gov = GovernanceState::new(true);
        let scope = ScopeId(77);
        let t0 = 1_766_160_000_000i64;
        let t1 = t0 + 60_000;
        let t15 = t0 + 15 * 60_000 + 4_000;

        for (p, inst) in [("p0", "i0"), ("p1", "i1")] {
            let packed = pack(&[
                ("__name__", "traffic"),
                ("pod", p),
                ("instance", inst),
                ("env", "fixed"),
            ]);
            let sid = gov.registry.intern_from_packed(scope, &packed);
            gov.registry.add_active(scope, sid, 1);
            gov.churn
                .record_new_series_packed(&mut gov.registry, t0, scope, &packed);
        }
        for (p, inst) in [("newp0", "i0"), ("newp1", "i1")] {
            let packed = pack(&[
                ("__name__", "traffic"),
                ("pod", p),
                ("instance", inst),
                ("env", "fixed"),
            ]);
            let sid = gov.registry.intern_from_packed(scope, &packed);
            gov.registry.add_active(scope, sid, 1);
            gov.churn
                .record_new_series_packed(&mut gov.registry, t1, scope, &packed);
        }

        let rejected = pack(&[("__name__", "rejected_only"), ("zz", "redacted")]);
        let msg = gov.explain_quota_exceeded(
            scope,
            "q:onlypod",
            None,
            QuotaDimension::ActiveSeries,
            4,
            5,
            QuotaLimits {
                max_active_series: 4,
                ..QuotaLimits::default()
            },
            None,
            &[rejected.as_slice()],
            t15,
        );
        assert!(
            msg.contains("attribution_scope=local_node("),
            "429 must explicitly declare local node scope, window, and denominator: {msg}"
        );
        assert!(
            !msg.contains("instance(2 vals, 1/2 = 50.00% confirmed_15m)"),
            "429 must NEVER equal-split unchanged `instance` as 50.00% confirmed_15m: {msg}"
        );
        assert!(
            !msg.contains("rejected_only") && !msg.contains("redacted"),
            "rejected batch must never leak into confirmed 429: {msg}"
        );
    }

    #[test]
    fn w8_b_429_exact_local_attribution_covers_all_seven_skew_cases_and_incomplete_guards() {
        let scope = ScopeId(88);
        let t0 = 1_766_160_000_000i64;
        let t15 = t0 + 15 * 60_000 + 4_000;
        let bucket_start_ms = governance_window_start_ms((t15 / 1000) * 1000, 15 * 60 * 1000);
        let continuous_since_ms = t0; // continuous across baseline -> Established

        let make_tuple = |p: &str, inst: &str| SeriesLabelTuple {
            scope_id: scope.0,
            metric: "traffic".to_owned(),
            labels: vec![
                ("env".to_owned(), b"fixed".to_vec()),
                ("instance".to_owned(), inst.as_bytes().to_vec()),
                ("pod".to_owned(), p.as_bytes().to_vec()),
            ],
        };
        let mut base = MetricBaselineSummary::default();
        base.add_series_labels(&make_tuple("p0", "i0").labels);
        base.add_series_labels(&make_tuple("p1", "i1").labels);
        let baselines = BTreeMap::from([((scope.0, "traffic".to_owned()), base)]);

        // All 7 skew cases: (name, pod_new, inst_new, dim, want_pod_pct, want_inst_pct)
        type SkewCase<'a> = (
            &'a str,
            usize,
            usize,
            QuotaDimension,
            Option<&'a str>,
            Option<&'a str>,
        );
        let cases: &[SkewCase<'_>] = &[
            (
                "q:onlypod",
                2,
                0,
                QuotaDimension::ActiveSeries,
                Some("pod(2 vals, 2/2 = 100.00% confirmed_15m)"),
                None,
            ),
            (
                "q:onlyinstance",
                0,
                2,
                QuotaDimension::ActiveSeries,
                None,
                Some("instance(2 vals, 2/2 = 100.00% confirmed_15m)"),
            ),
            (
                "q:morepod",
                10,
                2,
                QuotaDimension::ActiveSeries,
                Some("pod(10 vals, 10/12 = 83.33% confirmed_15m)"),
                Some("instance(2 vals, 2/12 = 16.67% confirmed_15m)"),
            ),
            (
                "q:moreinstance",
                2,
                10,
                QuotaDimension::ActiveSeries,
                Some("pod(2 vals, 2/12 = 16.67% confirmed_15m)"),
                Some("instance(10 vals, 10/12 = 83.33% confirmed_15m)"),
            ),
            (
                "q:rate",
                10,
                2,
                QuotaDimension::NewSeriesRate,
                Some("pod(10 vals, 10/12 = 83.33% confirmed_15m)"),
                Some("instance(2 vals, 2/12 = 16.67% confirmed_15m)"),
            ),
            (
                "q:even",
                2,
                2,
                QuotaDimension::ActiveSeries,
                Some("pod(2 vals, 2/4 = 50.00% confirmed_15m)"),
                Some("instance(2 vals, 2/4 = 50.00% confirmed_15m)"),
            ),
            ("q:aged", 0, 0, QuotaDimension::ActiveSeries, None, None),
        ];

        for &(route, a, b, dim, want_pod, want_inst) in cases {
            let mut created = Vec::new();
            for j in 0..a {
                created.push(make_tuple(&format!("newp{j}"), &format!("i{}", j % 2)));
            }
            for j in 0..b {
                created.push(make_tuple(&format!("p{}", j % 2), &format!("newi{j}")));
            }
            let local = compute_local_scope_15m_attribution(
                scope,
                &baselines,
                &created,
                continuous_since_ms,
                bucket_start_ms,
                false,
                false,
                false,
                true,
            );
            assert_eq!(local.incomplete_reason, None, "{route}");
            let mut gov = GovernanceState::new(true);
            let sid = gov.registry.intern_from_packed(
                scope,
                &pack(&[
                    ("__name__", "traffic"),
                    ("pod", "p0"),
                    ("instance", "i0"),
                    ("env", "fixed"),
                ]),
            );
            gov.registry.add_active(scope, sid, (2 + a + b) as u64);
            let msg = gov.explain_quota_exceeded_exact(
                scope,
                route,
                None,
                dim,
                (2 + a + b) as u64,
                (3 + a + b) as u64,
                QuotaLimits {
                    max_active_series: (2 + a + b) as u64,
                    ..QuotaLimits::default()
                },
                None,
                None,
                &[],
                t15,
                Some(2),
                Some(&local),
            );
            assert!(
                msg.contains(&format!(
                    "attribution_scope=local_node(node-2, primary_tablets, window=15m, confirmed_15m={})",
                    a + b
                )),
                "{route}: {msg}"
            );
            let want_metric_count = if dim == QuotaDimension::NewSeriesRate {
                a + b
            } else {
                2 + a + b
            };
            assert!(
                msg.contains(&format!("top_metrics=[traffic({want_metric_count})]")),
                "{route}: {msg}"
            );
            if let Some(p) = want_pod {
                assert!(msg.contains(p), "{route}: expected {p} in {msg}");
            } else {
                assert!(!msg.contains("pod("), "{route}: unexpected pod in {msg}");
            }
            if let Some(i) = want_inst {
                assert!(msg.contains(i), "{route}: expected {i} in {msg}");
            } else {
                assert!(
                    !msg.contains("instance("),
                    "{route}: unexpected instance in {msg}"
                );
            }
            assert!(
                !msg.contains("env("),
                "{route}: constant env must not appear: {msg}"
            );
            if a + b == 0 {
                assert!(msg.contains("confirmed_15m=0"), "{route}: {msg}");
            }
        }

        // Incomplete / restart / budget overflow / decode overflow guards must NEVER fabricate shares.
        let created2 = vec![make_tuple("newp0", "i0"), make_tuple("newp1", "i1")];
        let restart_gap = compute_local_scope_15m_attribution(
            scope,
            &baselines,
            &created2,
            t15 - 30_000, // restarted 30s ago with recovered pre-existing baseline!
            bucket_start_ms,
            false,
            false,
            false,
            true,
        );
        assert_eq!(restart_gap.incomplete_reason, Some("history_gap"));
        assert!(restart_gap.by_label.is_empty());

        let budget_ovf = compute_local_scope_15m_attribution(
            scope,
            &baselines,
            &created2,
            continuous_since_ms,
            bucket_start_ms,
            true,
            false,
            false,
            true,
        );
        assert_eq!(budget_ovf.incomplete_reason, Some("budget_overflow"));
        assert!(budget_ovf.by_label.is_empty());

        let decode_ovf = compute_local_scope_15m_attribution(
            scope,
            &baselines,
            &created2,
            continuous_since_ms,
            bucket_start_ms,
            false,
            false,
            true,
            true,
        );
        assert_eq!(decode_ovf.incomplete_reason, Some("decode_budget_exceeded"));
        assert!(decode_ovf.by_label.is_empty());
    }

    #[test]
    fn w8_d2_snapshot_cache_multi_reader_and_linear_paging_timing() {
        let created: Vec<SeriesLabelTuple> = (0..4_000usize)
            .map(|i| SeriesLabelTuple {
                scope_id: 2,
                metric: "traffic0".to_owned(),
                labels: vec![("pod0".to_owned(), format!("{i}").into_bytes())],
            })
            .collect();
        let scope_hash = compute_scope_filter_hash(Some(&[2]));
        let cut_ms = 1_766_168_400_000i64;
        let cont_since = cut_ms - 1_200_000;
        let expires_at = cut_ms + GOVERNANCE_SNAPSHOT_TTL_MS;
        let t0 = std::time::Instant::now();
        let pages = slice_governance_v2_pages(
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                active_by_scope_total: BTreeMap::from([(2, 4_000)]),
                ..Default::default()
            },
            BTreeMap::new(),
            created,
            Vec::new(),
            cut_ms,
            cont_since,
            901,
            scope_hash,
            900_000,
            expires_at,
            Some(128 * 1024),
        )
        .expect("slicing 4k tuples under 128 KiB must succeed");
        let elapsed_ms = t0.elapsed().as_millis();
        eprintln!(
            "w8_d2_timing_4k_tuples pages={} elapsed_ms={elapsed_ms}",
            pages.len()
        );
        assert!(pages.len() >= 2, "must span multiple pages");

        // Multi-reader safety: reader 1 reaching the last page must NOT delete the snapshot
        // for reader 2 before TTL expiry.
        let mut cache = GovernanceSnapshotCache::default();
        cache.insert(
            901,
            scope_hash,
            900_000,
            cut_ms,
            expires_at,
            pages.clone(),
            BTreeMap::new(),
            cut_ms,
        );
        let mut cur = pages[0].next_cursor.clone();
        while let Some(c) = cur {
            let p = cache
                .get_page(&c, scope_hash, 900_000, Some(cut_ms), cut_ms + 50)
                .expect("reader 1 must read all pages");
            cur = p.next_cursor;
        }
        let first_cur = pages[0].next_cursor.clone().expect("cursor 1");
        let r2 = cache.get_page(&first_cur, scope_hash, 900_000, Some(cut_ms), cut_ms + 60);
        assert!(
            r2.is_ok(),
            "reader 2 must still fetch page 1 before TTL after reader 1 finished: {r2:?}"
        );
    }

    #[test]
    fn w8_d2_linear_paging_100001_constant_factor_exact_merge_cancel_and_limits() {
        let count = 100_001usize;
        let created: Vec<SeriesLabelTuple> = (0..count)
            .map(|i| SeriesLabelTuple {
                scope_id: 2,
                metric: "traffic0".to_owned(),
                labels: vec![("pod0".to_owned(), format!("{i}").into_bytes())],
            })
            .collect();
        let scope_hash = compute_scope_filter_hash(Some(&[2]));
        let cut_ms = 1_766_168_400_000i64;
        let cont_since = cut_ms - 1_200_000;
        let expires_at = cut_ms + GOVERNANCE_SNAPSHOT_TTL_MS;
        let t0 = std::time::Instant::now();
        let (pages, total_wire_bytes, total_encoded_bytes) = slice_governance_v2_pages_cancellable(
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                active_by_scope_total: BTreeMap::from([(2, count as u64)]),
                ..Default::default()
            },
            BTreeMap::new(),
            created.clone(),
            Vec::new(),
            cut_ms,
            cont_since,
            902,
            scope_hash,
            900_000,
            expires_at,
            Some(GOVERNANCE_RPC_TARGET_PAGE_BYTES),
            &mut || false,
        )
        .expect("100001 linear slicing must succeed");
        let elapsed_ms = t0.elapsed().as_millis();
        eprintln!(
            "w8_d2_linear_100001 pages={} wire_bytes={} encoded_bytes={} ratio={:.2}x elapsed_ms={elapsed_ms}",
            pages.len(),
            total_wire_bytes,
            total_encoded_bytes,
            total_encoded_bytes as f64 / total_wire_bytes.max(1) as f64
        );
        assert!(pages.len() >= 2 && pages.len() <= MAX_GOVERNANCE_PAGES_PER_NODE);
        assert!(
            total_encoded_bytes <= total_wire_bytes.saturating_mul(3),
            "encoding must be linear O(N): encoded={total_encoded_bytes}, wire={total_wire_bytes}"
        );

        // Verify exact frame budget on every page and exact lossless merge vs unpaginated oracle.
        let mut merged_created = Vec::with_capacity(count);
        for (idx, p) in pages.iter().enumerate() {
            let wire_len = serde_json::to_vec(p).expect("encode").len();
            assert!(
                wire_len + GOVERNANCE_RESULT_ENVELOPE_BYTES <= GOVERNANCE_RPC_TARGET_PAGE_BYTES,
                "page {idx} wire_len={wire_len} exceeded 1 MiB target"
            );
            if idx + 1 < pages.len() {
                assert_eq!(p.next_cursor.as_ref().expect("cursor").page_index, idx + 1);
            } else {
                assert!(p.next_cursor.is_none());
            }
            if let Some(c) = &p.exact_created_page {
                merged_created.extend(c.iter().cloned());
            }
        }
        assert_eq!(merged_created.len(), count);
        assert_eq!(merged_created, created);

        // Cooperative cancel mid-slicing must abort promptly.
        let mut checks = 0usize;
        let aborted = slice_governance_v2_pages_cancellable(
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                ..Default::default()
            },
            BTreeMap::new(),
            created.iter().take(10_000).cloned().collect(),
            Vec::new(),
            cut_ms,
            cont_since,
            903,
            scope_hash,
            900_000,
            expires_at,
            Some(64 * 1024),
            &mut || {
                checks += 1;
                checks >= 3
            },
        );
        assert!(aborted.is_err(), "cancelled slicing must abort");

        // > 64 page ceiling must fail explicitly rather than truncating silently.
        let too_many_pages = slice_governance_v2_pages_cancellable(
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                ..Default::default()
            },
            BTreeMap::new(),
            created.iter().take(6_000).cloned().collect(),
            Vec::new(),
            cut_ms,
            cont_since,
            904,
            scope_hash,
            900_000,
            expires_at,
            Some(4 * 1024),
            &mut || false,
        );
        assert!(
            too_many_pages
                .as_ref()
                .is_err_and(|e| e.contains("maximum page count")),
            "must reject > 64 pages cleanly: {too_many_pages:?}"
        );

        // Cache insert_with_size must fail closed when exceeding GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES.
        let mut cache = GovernanceSnapshotCache::default();
        let over = cache.insert_with_size(
            905,
            scope_hash,
            900_000,
            cut_ms,
            expires_at,
            pages,
            BTreeMap::new(),
            GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES + 1,
            cut_ms,
        );
        assert!(
            over.is_err(),
            "oversized snapshot must fail closed before returning orphan cursor"
        );
    }

    #[test]
    fn w8_d4_bounded_exact_100001_200001_mixed_baseline_and_tiny_workspace_oracle_parity() {
        use hourwing_tablet_contract::{
            CanonicalLabel, Epoch, OriginSeq, SeriesDef, SlotId, SlotRange, TabletSeq,
        };

        let scope = ScopeId(2);
        let t15 = 1_766_168_400_000i64;
        let bucket_start_ms = governance_window_start_ms(t15, 15 * 60 * 1000);
        let cont_since = bucket_start_ms - 60_000;

        let add_bit = |map: &mut BTreeMap<(TabletId, u64), u64>, tid: TabletId, sid: SeriesId| {
            let blk = sid.0 >> 6;
            let bit = 1u64 << (sid.0 & 63);
            *map.entry((tid, blk)).or_default() |= bit;
        };

        // 1. Scale boundary: 99_999, 100_000, 100_001, 100_002, 200_001 initial IDs MUST ALL
        //    produce exact 100.00% attribution with ZERO `decode_budget_exceeded` degradation!
        let mut dir_big =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 4095).unwrap());
        let mut all_created = BTreeMap::new();
        for i in 1..=200_001u64 {
            let sid = SeriesId::encode(SlotId(0), i).expect("encode sid");
            let def = SeriesDef::new(
                scope,
                sid,
                vec![
                    CanonicalLabel::new("__name__", "traffic0").unwrap(),
                    CanonicalLabel::new("env", "steady").unwrap(),
                    CanonicalLabel::new("pod0", format!("{i}")).unwrap(),
                ],
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .unwrap();
            dir_big.apply_series_def(def).unwrap();
            add_bit(&mut all_created, TabletId(1), sid);

            if matches!(i, 99_999 | 100_000 | 100_001 | 100_002 | 200_001) {
                let dirs = BTreeMap::from([(TabletId(1), Arc::new(dir_big.clone()))]);
                let blocks = ScopeWindowBlocks {
                    baseline_blocks: BTreeMap::new(),
                    created_blocks: all_created.clone(),
                    budget_incomplete: false,
                };
                let t0 = std::time::Instant::now();
                let res = compute_local_scope_15m_attribution_bounded(
                    &blocks,
                    &dirs,
                    cont_since,
                    bucket_start_ms,
                    false,
                    true,
                    DEFAULT_429_WORKSPACE_BYTES,
                    &mut || false,
                )
                .expect("bounded exact must not abort");
                eprintln!(
                    "w8_d4_initial_exact n={i} elapsed_ms={} by_label={:?}",
                    t0.elapsed().as_millis(),
                    res.by_label
                );
                assert_eq!(res.incomplete_reason, None, "n={i} must be exact");
                assert_eq!(res.confirmed_15m_total, i);
                assert_eq!(res.metric_new_counts.get("traffic0").copied(), Some(i));
                assert_eq!(res.by_label.get("pod0").copied(), Some((i, i)));
                assert!(!res.by_label.contains_key("env"));
            }
        }

        // 2. Mixed baseline + created crossing 100k: 100_000 baseline + 2 new pod0 -> exact 2/2 = 100%!
        let mut base_100k = BTreeMap::new();
        for i in 1..=100_000u64 {
            let sid = SeriesId::encode(SlotId(0), i).unwrap();
            add_bit(&mut base_100k, TabletId(1), sid);
        }
        let mut new_2 = BTreeMap::new();
        for i in 100_001..=100_002u64 {
            let sid = SeriesId::encode(SlotId(0), i).unwrap();
            add_bit(&mut new_2, TabletId(1), sid);
        }
        let dirs_big = BTreeMap::from([(TabletId(1), Arc::new(dir_big))]);
        let mixed_res = compute_local_scope_15m_attribution_bounded(
            &ScopeWindowBlocks {
                baseline_blocks: base_100k,
                created_blocks: new_2,
                budget_incomplete: false,
            },
            &dirs_big,
            cont_since,
            bucket_start_ms,
            false,
            true,
            DEFAULT_429_WORKSPACE_BYTES,
            &mut || false,
        )
        .expect("mixed 100k+2");
        assert_eq!(mixed_res.incomplete_reason, None);
        assert_eq!(mixed_res.confirmed_15m_total, 2);
        assert_eq!(mixed_res.by_label.get("pod0").copied(), Some((2, 2)));
        assert!(!mixed_res.by_label.contains_key("env"));

        // 3. Differential Oracle Parity under TINY workspace (512 B forcing BOTH baseline semi-join
        //    AND cursor-window distinct paging!) vs `compute_local_scope_15m_attribution` Oracle:
        //    covers multi-shard, 1/2/3-way largest-remainder ties, mandatory absent vs optional absent,
        //    recombination, 26th label changing, long values & Unicode, same label across metrics.
        let mut dir1 = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 4095).unwrap());
        let mut dir2 = ReplicaSeriesDirectory::new(TabletId(2), SlotRange::new(0, 4095).unwrap());
        let mut b_blocks = BTreeMap::new();
        let mut c_blocks = BTreeMap::new();
        let mut oracle_baselines: BTreeMap<(u32, String), MetricBaselineSummary> = BTreeMap::new();
        let mut oracle_created: Vec<SeriesLabelTuple> = Vec::new();
        let mut next_local = 1u64;

        let mut push_series = |tid: TabletId, is_base: bool, mut pairs: Vec<(&str, String)>| {
            pairs.sort_by_key(|(k, _)| *k);
            let sid = SeriesId::encode(SlotId(0), next_local).unwrap();
            next_local += 1;
            let labels: Vec<CanonicalLabel> = pairs
                .iter()
                .map(|(k, v)| CanonicalLabel::new(*k, v.as_str()).unwrap())
                .collect();
            let def = SeriesDef::new(
                scope,
                sid,
                labels,
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .unwrap();
            if tid == TabletId(1) {
                dir1.apply_series_def(def).unwrap();
            } else {
                dir2.apply_series_def(def).unwrap();
            }
            let dir_ref = if tid == TabletId(1) { &dir1 } else { &dir2 };
            let tuple = SeriesLabelTuple::from_directory(scope.0, dir_ref, sid).unwrap();
            if is_base {
                add_bit(&mut b_blocks, tid, sid);
                oracle_baselines
                    .entry((scope.0, tuple.metric.clone()))
                    .or_default()
                    .add_series_labels(&tuple.labels);
            } else {
                add_bit(&mut c_blocks, tid, sid);
                oracle_created.push(tuple);
            }
        };

        // Metric A (established, multi-shard): baseline has mandatory `env`, `pod`, `inst`, plus optional `opt`.
        for i in 0..8usize {
            let mut row = vec![
                ("__name__", "metric_a".to_owned()),
                ("env", "prod".to_owned()),
                ("pod", format!("p{i}")),
                ("inst", format!("i{}", i % 3)),
            ];
            if i % 2 == 0 {
                row.push(("opt", format!("o{i}")));
            }
            push_series(
                if i % 2 == 0 { TabletId(1) } else { TabletId(2) },
                true,
                row,
            );
        }
        // Recombination (existing p0 + existing i2, both in baseline)
        push_series(
            TabletId(1),
            false,
            vec![
                ("__name__", "metric_a".to_owned()),
                ("env", "prod".to_owned()),
                ("pod", "p0".to_owned()),
                ("inst", "i2".to_owned()),
            ],
        );
        // 2-way tie (pod + inst both new, same value across shard 1 & shard 2 to verify cross-shard dedup)
        for tid in [TabletId(1), TabletId(2)] {
            push_series(
                tid,
                false,
                vec![
                    ("__name__", "metric_a".to_owned()),
                    ("env", "prod".to_owned()),
                    ("pod", "new_pod_unicode_🔥".to_owned()),
                    ("inst", "new_inst_long_value_0123456789abcdef".to_owned()),
                ],
            );
        }
        // 3-way tie (pod + inst + mandatory `env` absent!)
        push_series(
            TabletId(2),
            false,
            vec![
                ("__name__", "metric_a".to_owned()),
                ("pod", "p_three".to_owned()),
                ("inst", "i_three".to_owned()),
            ],
        );
        // Metric B (initial, 26 labels where ONLY label z25 changes!)
        for v in ["v0", "v1", "v2"] {
            let mut row = vec![("__name__", "metric_b".to_owned())];
            for k in 0..25 {
                row.push((
                    Box::leak(format!("lbl_{k:02}").into_boxed_str()),
                    "const".to_owned(),
                ));
            }
            row.push(("z25", v.to_owned()));
            push_series(TabletId(1), false, row);
        }

        let oracle = compute_local_scope_15m_attribution(
            scope,
            &oracle_baselines,
            &oracle_created,
            cont_since,
            bucket_start_ms,
            false,
            false,
            false,
            true,
        );
        let dirs_multi =
            BTreeMap::from([(TabletId(1), Arc::new(dir1)), (TabletId(2), Arc::new(dir2))]);
        let blocks_multi = ScopeWindowBlocks {
            baseline_blocks: b_blocks,
            created_blocks: c_blocks,
            budget_incomplete: false,
        };
        for budget in [DEFAULT_429_WORKSPACE_BYTES, 512usize] {
            let got = compute_local_scope_15m_attribution_bounded(
                &blocks_multi,
                &dirs_multi,
                cont_since,
                bucket_start_ms,
                false,
                true,
                budget,
                &mut || false,
            )
            .expect("bounded exact must succeed");
            assert_eq!(
                got, oracle,
                "bounded aggregator at workspace={budget} diverged from exact Oracle"
            );
        }

        // 4. Honest incomplete guards preserved (history_gap, budget_overflow, missing_directory).
        let gap = compute_local_scope_15m_attribution_bounded(
            &blocks_multi,
            &dirs_multi,
            bucket_start_ms + 30_000,
            bucket_start_ms,
            false,
            true,
            512,
            &mut || false,
        )
        .unwrap();
        assert_eq!(gap.incomplete_reason, Some("history_gap"));
        assert!(gap.by_label.is_empty());

        let mut ovf_blocks = blocks_multi.clone();
        ovf_blocks.budget_incomplete = true;
        let ovf = compute_local_scope_15m_attribution_bounded(
            &ovf_blocks,
            &dirs_multi,
            cont_since,
            bucket_start_ms,
            false,
            true,
            512,
            &mut || false,
        )
        .unwrap();
        assert_eq!(ovf.incomplete_reason, Some("budget_overflow"));

        let missing = compute_local_scope_15m_attribution_bounded(
            &blocks_multi,
            &dirs_multi,
            cont_since,
            bucket_start_ms,
            true,
            true,
            512,
            &mut || false,
        )
        .unwrap();
        assert_eq!(missing.incomplete_reason, Some("missing_directory"));
    }

    #[test]
    fn w8_compact_rpc34_205k_15_label_high_churn_stays_sub_mib_single_page_and_zero_partial() {
        use hourwing_tablet_contract::{
            CanonicalLabel, Epoch, OriginSeq, SeriesDef, SlotId, SlotRange, TabletSeq,
        };

        let scope = ScopeId(2);
        let cut_ms = 1_766_168_400_000i64;
        let cont_since = cut_ms - 60_000; // brand-new cluster (Initial mode, matches churn_20pct_20k)
        let expires_at = cut_ms + GOVERNANCE_SNAPSHOT_TTL_MS;
        let scope_hash = compute_scope_filter_hash(None);

        let mut dir = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 4095).unwrap());
        let mut created_blocks: BTreeMap<(TabletId, u64), u64> = BTreeMap::new();
        let total_series = 205_000u64;

        for i in 1..=total_series {
            let sid = SeriesId::encode(SlotId(0), i).expect("encode sid");
            let metric = format!("metric_{}", i % 10);
            let mut labels = Vec::with_capacity(16);
            labels.push(CanonicalLabel::new("__name__", metric).unwrap());
            for s in 0..13 {
                labels.push(
                    CanonicalLabel::new(format!("static_{s:02}"), format!("val_{s:02}")).unwrap(),
                );
            }
            labels.push(CanonicalLabel::new("pod", format!("pod-churn-{i:06}")).unwrap());
            labels.push(
                CanonicalLabel::new(
                    "instance",
                    format!("10.{}.{}.{}:8080", (i >> 16) & 255, (i >> 8) & 255, i & 255),
                )
                .unwrap(),
            );
            labels.sort_by(|a, b| a.name.cmp(&b.name));
            let def = SeriesDef::new(
                scope,
                sid,
                labels,
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .unwrap();
            dir.apply_series_def(def).unwrap();
            let blk = sid.0 >> 6;
            let bit = 1u64 << (sid.0 & 63);
            *created_blocks.entry((TabletId(1), blk)).or_default() |= bit;
        }

        let dirs = BTreeMap::from([(TabletId(1), Arc::new(dir))]);
        let blocks = ScopeWindowBlocks {
            baseline_blocks: BTreeMap::new(),
            created_blocks,
            budget_incomplete: false,
        };
        let t0 = std::time::Instant::now();
        let (compact_entries, missing) =
            build_compact_metrics_for_scope_streaming(scope, &blocks, &dirs, &mut || false)
                .expect("compact streaming build must succeed");
        let build_ms = t0.elapsed().as_millis();
        assert!(!missing);
        assert_eq!(compact_entries.len(), 10);

        let (pages, total_wire_bytes, _) = slice_governance_compact_pages_cancellable(
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                active_by_scope_total: BTreeMap::from([(scope.0, total_series)]),
                ..Default::default()
            },
            compact_entries,
            Vec::new(),
            cut_ms,
            cont_since,
            1001,
            scope_hash,
            900_000,
            expires_at,
            Some(GOVERNANCE_RPC_TARGET_PAGE_BYTES),
            &mut || false,
        )
        .expect("compact paging must succeed for 205k 15-label series");
        eprintln!(
            "w8_compact_205k_15lbl build_ms={build_ms} pages={} wire_bytes={} blocks_bytes={}",
            pages.len(),
            total_wire_bytes,
            blocks.approx_bytes()
        );
        assert_eq!(
            pages.len(),
            1,
            "205k 15-label series must fit in 1 single page"
        );
        assert!(
            total_wire_bytes < 100 * 1024,
            "expected sub-100 KiB payload for 205k 15-label series (down from 72 MiB), got {total_wire_bytes} B"
        );

        let mut cache = GovernanceSnapshotCache::default();
        let blocks_map = Arc::new(BTreeMap::from([(scope, blocks.clone())]));
        let cache_bytes = total_wire_bytes.saturating_add(blocks.approx_bytes());
        assert!(
            cache_bytes < GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES / 16,
            "cache footprint {cache_bytes} must be far under 16 MiB budget"
        );
        cache
            .insert_compact_with_size(
                1001,
                scope_hash,
                900_000,
                cut_ms,
                expires_at,
                pages.clone(),
                Some(blocks_map),
                cache_bytes,
                cut_ms,
            )
            .expect("compact snapshot must fit comfortably in snapshot cache");

        // Aggregate across 3 identical-scale nodes (615k total series) -> partial=false & exact attribution!
        let snaps = vec![pages[0].clone(), pages[0].clone(), pages[0].clone()];
        let report = GovernanceCollectionReport {
            total_nodes: 3,
            complete_nodes: 3,
            ..Default::default()
        };
        let (exact_opt, coverage) =
            build_cluster_exact_attribution_and_coverage(&snaps, &report, 900, cut_ms);
        assert_ne!(coverage.coverage_status, "partial_nodes");
        let exact = exact_opt.expect("compact exact attribution");
        let total_attr: u64 = exact.metrics.values().map(|m| m.initial_new).sum();
        assert_eq!(total_attr, total_series * 3);
        for attr in exact.metrics.values() {
            assert_eq!(attr.baseline_kind, BaselineKind::Initial);
            assert_eq!(attr.incomplete, 0);
            let attributed_keys: BTreeSet<&str> = attr
                .initial_distribution
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(
                attributed_keys,
                BTreeSet::from(["instance", "pod"]),
                "only changing labels pod/instance may be attributed; static_00..12 must be 0"
            );
        }
    }

    #[test]
    fn w8_compact_rpc34_cross_primary_established_baseline_refine_and_oracle_parity() {
        use hourwing_tablet_contract::{
            CanonicalLabel, Epoch, OriginSeq, SeriesDef, SlotId, SlotRange, TabletSeq,
        };

        let scope = ScopeId(2);
        let cut_ms = 1_766_168_400_000i64;
        let cont_since = cut_ms - 1_200_000; // continuous across 15m window

        let mut dir_a = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 4095).unwrap());
        let mut dir_b = ReplicaSeriesDirectory::new(TabletId(2), SlotRange::new(0, 4095).unwrap());
        let mut blocks_a = ScopeWindowBlocks::default();
        let mut blocks_b = ScopeWindowBlocks::default();
        let mut oracle_base: BTreeMap<(u32, String), MetricBaselineSummary> = BTreeMap::new();
        let mut oracle_created: Vec<SeriesLabelTuple> = Vec::new();
        let mut next_id = 1u64;

        let mut add = |on_a: bool, is_base: bool, mut pairs: Vec<(&str, &str)>| {
            pairs.sort_by_key(|(k, _)| *k);
            let sid = SeriesId::encode(SlotId(0), next_id).unwrap();
            next_id += 1;
            let labels: Vec<CanonicalLabel> = pairs
                .iter()
                .map(|(k, v)| CanonicalLabel::new(*k, *v).unwrap())
                .collect();
            let def = SeriesDef::new(
                scope,
                sid,
                labels,
                OriginSeq::new(Epoch(1), TabletSeq(1), 0),
            )
            .unwrap();
            let tid = if on_a { TabletId(1) } else { TabletId(2) };
            let blk = sid.0 >> 6;
            let bit = 1u64 << (sid.0 & 63);
            let tuple = if on_a {
                dir_a.apply_series_def(def).unwrap();
                let t = SeriesLabelTuple::from_directory(scope.0, &dir_a, sid).unwrap();
                if is_base {
                    *blocks_a.baseline_blocks.entry((tid, blk)).or_default() |= bit;
                } else {
                    *blocks_a.created_blocks.entry((tid, blk)).or_default() |= bit;
                }
                t
            } else {
                dir_b.apply_series_def(def).unwrap();
                let t = SeriesLabelTuple::from_directory(scope.0, &dir_b, sid).unwrap();
                if is_base {
                    *blocks_b.baseline_blocks.entry((tid, blk)).or_default() |= bit;
                } else {
                    *blocks_b.created_blocks.entry((tid, blk)).or_default() |= bit;
                }
                t
            };
            if is_base {
                oracle_base
                    .entry((scope.0, tuple.metric.clone()))
                    .or_default()
                    .add_series_labels(&tuple.labels);
            } else {
                oracle_created.push(tuple);
            }
        };

        // 1. Cross-primary baseline union (Primary A has ALL baseline; Primary B has 0 baseline + 60 created).
        for l in 0..12 {
            let le = Box::leak(format!("0.{l:02}").into_boxed_str());
            for p in 0..5 {
                let path = Box::leak(format!("/p{p}").into_boxed_str());
                add(
                    true,
                    true,
                    vec![
                        ("__name__", "http_dur"),
                        ("env", "prod"),
                        ("le", le),
                        ("path", path),
                        ("pod", "pod-old"),
                    ],
                );
                add(
                    false,
                    false,
                    vec![
                        ("__name__", "http_dur"),
                        ("env", "prod"),
                        ("le", le),
                        ("path", path),
                        ("pod", "pod-new-1"),
                    ],
                );
            }
        }
        // Recombination + co-change + ABSENT vs "" on Primary B for `http_dur`.
        add(
            false,
            false,
            vec![
                ("__name__", "http_dur"),
                ("env", "prod"),
                ("le", "0.00"),
                ("path", "/p1"),
                ("pod", "pod-old"),
            ],
        );
        add(
            false,
            false,
            vec![
                ("__name__", "http_dur"),
                ("env", "prod"),
                ("le", "0.00"),
                ("path", "/p1"),
            ], // mandatory `pod` ABSENT!
        );
        add(
            false,
            false,
            vec![
                ("__name__", "http_dur"),
                ("env", "prod"),
                ("le", "0.00"),
                ("path", "/p-new"),
                ("pod", "pod-co-1"),
            ], // 2-way co-change (path + pod)
        );
        add(
            false,
            false,
            vec![
                ("__name__", "http_dur"),
                ("env", "prod"),
                ("le", "0.00"),
                ("path", "/p-new"),
                ("pod", "pod-co-2"),
            ], // 2-way co-change (path + pod)
        );

        // 2. Cross-node Initial metric: Node A has region="us-east", env="prod"; Node B has region="us-west", env="prod".
        //    Globally `region` has 2 values (changing!) while `env` has 1 value (static -> 0!).
        add(
            true,
            false,
            vec![
                ("__name__", "cross_init"),
                ("env", "prod"),
                ("region", "us-east"),
            ],
        );
        add(
            false,
            false,
            vec![
                ("__name__", "cross_init"),
                ("env", "prod"),
                ("region", "us-west"),
            ],
        );

        let dirs_a = BTreeMap::from([(TabletId(1), Arc::new(dir_a))]);
        let dirs_b = BTreeMap::from([(TabletId(2), Arc::new(dir_b))]);
        let (entries_a, miss_a) =
            build_compact_metrics_for_scope_streaming(scope, &blocks_a, &dirs_a, &mut || false)
                .unwrap();
        let (entries_b, miss_b) =
            build_compact_metrics_for_scope_streaming(scope, &blocks_b, &dirs_b, &mut || false)
                .unwrap();
        assert!(!miss_a && !miss_b);

        let mut snaps = vec![
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
                cut_ms: Some(cut_ms),
                continuous_since_ms: Some(cont_since),
                exact_compact_metrics: Some(entries_a),
                ..Default::default()
            },
            NodeGovernanceSnapshot {
                enabled: true,
                wall_ms: cut_ms,
                accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
                cut_ms: Some(cut_ms),
                continuous_since_ms: Some(cont_since),
                exact_compact_metrics: Some(entries_b),
                ..Default::default()
            },
        ];

        // Plan and execute Round-2 refinement (ONLY node B needs refinement for `http_dur`, NOT `cross_init`).
        let plan = plan_compact_refinement(&snaps, 900, cut_ms);
        assert!(
            !plan.contains_key(&0),
            "node A had no created series for http_dur"
        );
        let b_queries = plan.get(&1).expect("node B must be refined for http_dur");
        assert_eq!(b_queries.len(), 1);
        assert_eq!(b_queries[0].metric, "http_dur");

        let b_blocks_map = BTreeMap::from([(scope, blocks_b)]);
        let refined_b =
            refine_compact_metrics_from_blocks(&b_blocks_map, &dirs_b, b_queries, &mut || false)
                .unwrap();
        apply_compact_refine_results(snaps[1].exact_compact_metrics.as_mut().unwrap(), &refined_b);

        let report = GovernanceCollectionReport {
            total_nodes: 2,
            complete_nodes: 2,
            ..Default::default()
        };
        let (exact_compact_opt, cov) =
            build_cluster_exact_attribution_and_coverage(&snaps, &report, 900, cut_ms);
        assert!(cov.baseline_complete);
        let exact_compact = exact_compact_opt.unwrap();

        // Compare against exact raw-tuple oracle!
        let http_tuples: Vec<SeriesLabelTuple> = oracle_created
            .iter()
            .filter(|t| t.metric == "http_dur")
            .cloned()
            .collect();
        let oracle_http = attribute_metric_exact(
            oracle_base.get(&(scope.0, "http_dur".to_owned())),
            true,
            &http_tuples,
        );
        let got_http = exact_compact
            .metrics
            .get(&(scope.0, "http_dur".to_owned()))
            .unwrap();
        assert_eq!(got_http.baseline_kind, BaselineKind::Established);
        assert_eq!(got_http.total_new, oracle_http.total_new);
        assert_eq!(got_http.recombination, oracle_http.recombination);
        assert_eq!(got_http.attributed_churn, oracle_http.attributed_churn);
        assert_eq!(got_http.by_label_churn, oracle_http.by_label_churn);
        assert_eq!(
            got_http.distinct_new_values_by_label,
            oracle_http.distinct_new_values_by_label
        );
        assert_eq!(got_http.by_label_churn.get("pod"), Some(&62));
        assert_eq!(got_http.by_label_churn.get("path"), Some(&1));
        assert_eq!(got_http.co_change_series_by_label.get("pod"), Some(&2));
        assert_eq!(got_http.co_change_series_by_label.get("path"), Some(&2));
        assert_eq!(got_http.recombination, 1);
        assert_eq!(got_http.by_label_churn.len(), 2);

        // Cross-node Initial metric: ONLY `region` attributed, `env` == 0!
        let got_init = exact_compact
            .metrics
            .get(&(scope.0, "cross_init".to_owned()))
            .unwrap();
        assert_eq!(got_init.baseline_kind, BaselineKind::Initial);
        assert_eq!(got_init.initial_distribution.get("region"), Some(&2));
        assert_eq!(got_init.initial_distribution.get("env"), None);
    }

    #[test]
    fn w8_compact_rpc34_mixed_version_compatibility_v1_legacy_v2_and_compact() {
        let cut_ms = 1_766_168_400_000i64;
        let cont_since = cut_ms - 1_200_000;

        // 1. Old v2 peer without `compact_mode` field ignores new optional request fields cleanly.
        #[derive(Deserialize)]
        struct LegacyV2Request {
            window_ms: i64,
            protocol_version: Option<u16>,
            projection: Option<GovernanceProjection>,
        }
        let new_req = CardinalityStatusRpcRequest {
            window_ms: 900_000,
            scopes: Some(vec![2]),
            protocol_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
            cut_ms: Some(cut_ms),
            projection: Some(GovernanceProjection::ExactAttributionPage),
            compact_mode: Some(true),
            ..Default::default()
        };
        let wire = serde_json::to_string(&new_req).unwrap();
        let parsed_by_old_v2: LegacyV2Request = serde_json::from_str(&wire).unwrap();
        assert_eq!(parsed_by_old_v2.window_ms, 900_000);
        assert_eq!(
            parsed_by_old_v2.protocol_version,
            Some(GOVERNANCE_RPC_PROTOCOL_V2)
        );
        assert_eq!(
            parsed_by_old_v2.projection,
            Some(GovernanceProjection::ExactAttributionPage)
        );

        // 2. Mixed cluster: Node 1 is NEW (compact), Node 2 is OLD v2 (raw baseline + tuples).
        let mut legacy_base = MetricBaselineSummary::default();
        legacy_base.add_series_labels(&[
            ("env".to_owned(), b"prod".to_vec()),
            ("pod".to_owned(), b"pod-old".to_vec()),
        ]);
        let legacy_snap = NodeGovernanceSnapshot {
            enabled: true,
            wall_ms: cut_ms,
            accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
            cut_ms: Some(cut_ms),
            continuous_since_ms: Some(cont_since),
            exact_baseline_page: Some(vec![MetricBaselinePageEntry {
                scope_id: 2,
                metric: "mixed_m".to_owned(),
                summary: legacy_base,
            }]),
            exact_created_page: Some(vec![SeriesLabelTuple {
                scope_id: 2,
                metric: "mixed_m".to_owned(),
                labels: vec![
                    ("env".to_owned(), b"prod".to_vec()),
                    ("pod".to_owned(), b"pod-new-legacy".to_vec()),
                ],
            }]),
            ..Default::default()
        };

        let mut env_sk = ValueSketch::default();
        env_sk.insert_bytes(b"prod");
        let mut pod_sk = ValueSketch::default();
        pod_sk.insert_bytes(b"pod-new-compact");
        let mut compact_snap = NodeGovernanceSnapshot {
            enabled: true,
            wall_ms: cut_ms,
            accepted_version: Some(GOVERNANCE_RPC_PROTOCOL_V2),
            cut_ms: Some(cut_ms),
            continuous_since_ms: Some(cont_since),
            exact_compact_metrics: Some(vec![CompactMetricAttributionEntry {
                scope_id: 2,
                metric: "mixed_m".to_owned(),
                baseline_series_count: 0,
                created_series_count: 1,
                labels: vec![
                    CompactLabelSummary {
                        label: "env".to_owned(),
                        created_values: Some(CompactValueSketch::from(&env_sk)),
                        ..Default::default()
                    },
                    CompactLabelSummary {
                        label: "pod".to_owned(),
                        created_values: Some(CompactValueSketch::from(&pod_sk)),
                        ..Default::default()
                    },
                ],
                local_combo_counts: Vec::new(),
            }]),
            ..Default::default()
        };

        // Simulate coordinator converting legacy snapshot + refining compact snapshot.
        let mut snaps = vec![compact_snap.clone(), legacy_snap.clone()];
        snaps[1].exact_compact_metrics = Some(compact_entries_from_legacy_snapshot(&snaps[1]));
        let plan = plan_compact_refinement(&snaps, 900, cut_ms);
        let q0 = plan
            .get(&0)
            .expect("compact node must refine against legacy baseline");
        let compact_ref = refine_legacy_tuples_with_queries(
            &[SeriesLabelTuple {
                scope_id: 2,
                metric: "mixed_m".to_owned(),
                labels: vec![
                    ("env".to_owned(), b"prod".to_vec()),
                    ("pod".to_owned(), b"pod-new-compact".to_vec()),
                ],
            }],
            q0,
        )
        .unwrap();
        apply_compact_refine_results(
            snaps[0].exact_compact_metrics.as_mut().unwrap(),
            &compact_ref,
        );
        let report = GovernanceCollectionReport {
            total_nodes: 2,
            complete_nodes: 2,
            ..Default::default()
        };
        let (exact_opt, cov) =
            build_cluster_exact_attribution_and_coverage(&snaps, &report, 900, cut_ms);
        assert!(cov.baseline_complete);
        let attr = exact_opt
            .unwrap()
            .metrics
            .get(&(2, "mixed_m".to_owned()))
            .cloned()
            .unwrap();
        assert_eq!(attr.total_new, 2);
        assert_eq!(attr.by_label_churn.get("pod"), Some(&2));
        assert_eq!(attr.by_label_churn.get("env"), None);

        // 3. Mixed v1 + compact peer falls back safely without panicking or fabricating exact attribution.
        compact_snap.accepted_version = Some(GOVERNANCE_RPC_PROTOCOL_V2);
        let v1_snap = NodeGovernanceSnapshot {
            enabled: true,
            wall_ms: cut_ms,
            accepted_version: None,
            ..Default::default()
        };
        let (v1_exact, v1_cov) = build_cluster_exact_attribution_and_coverage(
            &[compact_snap, v1_snap],
            &report,
            900,
            cut_ms,
        );
        assert!(v1_exact.is_none());
        assert!(!v1_cov.baseline_complete);
    }
}

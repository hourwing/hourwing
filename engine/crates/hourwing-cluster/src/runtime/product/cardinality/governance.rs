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

    fn intern_label_name_for_scope(&mut self, scope: ScopeId, name: &str) -> Option<u32> {
        if let Some(&id) = self.label_name_ids.get(name) {
            let seq = self.next_seq();
            if let Some(entry) = self.label_names.get_mut(&id) {
                entry.last_touched_seq = seq;
            }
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

    fn lookup_existing_schema(
        &mut self,
        scope: ScopeId,
        metric: &str,
        label_ids: &[u32],
        hash: u64,
    ) -> Option<u32> {
        let found = self.schema_buckets.get(&hash).and_then(|candidates| {
            candidates.iter().copied().find(|&sid| {
                self.schemas.get(&sid).is_some_and(|s| {
                    s.scope == scope
                        && s.metric.as_ref() == metric
                        && s.label_ids.as_ref() == label_ids
                })
            })
        })?;
        let seq = self.next_seq();
        if let Some(s) = self.schemas.get_mut(&found) {
            s.last_touched_seq = seq;
        }
        Some(found)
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

#[derive(Default)]
struct MetricChurnBucket {
    new_series: u64,
    label_values: FastHashMap<u32, ValueSketch>,
}

#[derive(Default)]
struct LabelChurnBucket {
    new_series: u64,
    values: ValueSketch,
}

#[derive(Default)]
struct ScopeChurnBucket {
    new_series: u64,
    overflow_new_series: u64,
    by_metric: FastHashMap<MetricKey, MetricChurnBucket>,
    by_label: FastHashMap<u32, LabelChurnBucket>,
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
    fn prune(&mut self, now_minute: i64, registry: &mut SchemaRegistry) {
        let min_keep = now_minute.saturating_sub(MAX_CHURN_BUCKETS);
        let mut dropped_any = false;
        while let Some((&m, _)) = self.buckets.first_key_value() {
            if m < min_keep {
                if let Some((_, bucket)) = self.buckets.pop_first() {
                    for sb in bucket.by_scope.values() {
                        for &lid in sb.by_label.keys() {
                            registry.dec_churn_ref(lid);
                        }
                        for mb in sb.by_metric.values() {
                            for &lid in mb.label_values.keys() {
                                registry.dec_churn_ref(lid);
                            }
                        }
                    }
                    dropped_any = true;
                }
            } else {
                break;
            }
        }
        if dropped_any {
            registry.recycle_zero_ref(64);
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
        self.prune(minute, registry);
        let mut metric = UNKNOWN_METRIC;
        let mut label_pairs: LabelScratch<(u32, u64)> = LabelScratch::new((0, 0));
        for (name, value) in PackedLabelsIter::new(packed) {
            if name == "__name__" {
                metric = value;
            } else if let Some(lid) = registry.intern_label_name_for_scope(scope, name) {
                if !label_pairs.push((lid, deterministic_hash64(value.as_bytes()))) {
                    break;
                }
            }
        }
        let bucket = self.buckets.entry(minute).or_default();
        let scope_bucket = bucket.by_scope.entry(scope).or_default();
        scope_bucket.new_series += 1;

        let named_key = MetricKey::Named(metric.into());
        let is_existing_named = scope_bucket.by_metric.contains_key(&named_key);
        let named_count = scope_bucket
            .by_metric
            .keys()
            .filter(|k| matches!(k, MetricKey::Named(_)))
            .count();
        let metric_key = if is_existing_named || named_count < MAX_CHURN_METRICS_PER_SCOPE_BUCKET {
            named_key
        } else {
            scope_bucket.overflow_new_series += 1;
            MetricKey::Overflow
        };
        let metric_entry = scope_bucket
            .by_metric
            .entry(metric_key.clone())
            .or_default();
        metric_entry.new_series += 1;
        // Overflow metrics are never attributed together as one fake metric.
        if matches!(metric_key, MetricKey::Named(_)) {
            for &(lid, vhash) in label_pairs.as_slice() {
                if let Some(sketch) = metric_entry.label_values.get_mut(&lid) {
                    sketch.insert_hash(vhash);
                } else {
                    let mut sketch = ValueSketch::default();
                    sketch.insert_hash(vhash);
                    metric_entry.label_values.insert(lid, sketch);
                    registry.inc_churn_ref(lid);
                }
            }
        }

        for &(lid, vhash) in label_pairs.as_slice() {
            if let Some(lbl) = scope_bucket.by_label.get_mut(&lid) {
                lbl.new_series += 1;
                lbl.values.insert_hash(vhash);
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
    }

    pub(crate) fn approx_bytes(&self) -> usize {
        let mut total = 0usize;
        for bucket in self.buckets.values() {
            for sb in bucket.by_scope.values() {
                total += sb.by_metric.allocation_size() + sb.by_label.allocation_size();
                for (key, mb) in &sb.by_metric {
                    if let MetricKey::Named(name) = key {
                        total += name.len();
                    }
                    total += mb.label_values.allocation_size();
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

pub(crate) struct GovernanceState {
    pub enabled: bool,
    pub registry: SchemaRegistry,
    pub churn: ChurnWindowTracker,
    pub minute_log: MinuteDeltaLog,
    pub quota_rejections: u64,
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
                for (metric_key, mb) in &sb.by_metric {
                    let MetricKey::Named(metric) = metric_key else {
                        continue;
                    };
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

    /// Shard-aware variant of [`Self::explain_quota_exceeded`] that explicitly distinguishes
    /// local shard budgets from cluster-wide configured limits while preserving tenant isolation.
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
            for schema in self.registry.schemas.values() {
                if schema.active_series > 0 && schema.scope == scope {
                    *metric_counts.entry(schema.metric.to_string()).or_default() +=
                        schema.active_series;
                }
            }
        }

        // Merge recent 15m churn window for this scope.
        let now_minute = wall_ms.div_euclid(CHURN_BUCKET_MS);
        let min_minute = now_minute.saturating_sub(14);
        for (_, bucket) in self.churn.buckets.range(min_minute..=now_minute) {
            if let Some(sb) = bucket.by_scope.get(&scope) {
                if dimension == QuotaDimension::NewSeriesRate {
                    for (m_key, mb) in &sb.by_metric {
                        if let MetricKey::Named(m) = m_key {
                            *metric_counts.entry(m.to_string()).or_default() += mb.new_series;
                        }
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
        let total_candidates = changing.len();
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
        if !top_metrics.is_empty() {
            let list: Vec<String> = top_metrics
                .iter()
                .map(|(m, c)| format!("{m}({c})"))
                .collect();
            msg.push_str("; top_metrics=[");
            msg.push_str(&list.join(", "));
            msg.push(']');
        }
        if !changing.is_empty() && total_candidates > 0 {
            let equal_pct = 100.0 / total_candidates as f64;
            let list: Vec<String> = changing
                .iter()
                .map(|(l, d, _)| format!("{l}({d} vals, {equal_pct:.1}% churn)"))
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

struct CachedGovernanceSnapshot {
    scope_filter_hash: u64,
    window_ms: i64,
    cut_ms: i64,
    expires_at_ms: i64,
    approx_bytes: usize,
    pages: Vec<NodeGovernanceSnapshot>,
    baselines: BTreeMap<(u32, String), MetricBaselineSummary>,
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
        self.prune_expired(now_ms);
        let approx_bytes: usize = pages
            .iter()
            .map(|p| serde_json::to_vec(p).map_or(0, |v| v.len()))
            .sum();
        if approx_bytes > GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES {
            return;
        }
        while self.entries.len() >= GOVERNANCE_SNAPSHOT_CACHE_MAX_ENTRIES
            || self.total_bytes.saturating_add(approx_bytes) > GOVERNANCE_SNAPSHOT_CACHE_MAX_BYTES
        {
            let Some((&oldest_id, _)) = self.entries.first_key_value() else {
                break;
            };
            if let Some(removed) = self.entries.remove(&oldest_id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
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
            },
        );
    }

    /// Validates cursor authorization, window, cut, and expiry, then returns the requested page.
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
        let Some(page) = entry.pages.get(cursor.page_index).cloned() else {
            return Err("governance snapshot page index out of bounds".to_owned());
        };
        let is_last = page.next_cursor.is_none();
        if is_last {
            if let Some(removed) = self.entries.remove(&cursor.snapshot_id) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
            }
        }
        Ok(page)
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

/// Slices a v2 governance response into pages strictly bounded by actual serialized JSON bytes
/// (`<= effective_budget`, default 1 MiB, hard ceiling `< 8 MiB`). Splits oversized single-metric
/// baseline summaries across chunks without double-counting `baseline_series_count`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn slice_governance_v2_pages(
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
) -> Result<Vec<NodeGovernanceSnapshot>, String> {
    let hard_cap = GOVERNANCE_RPC_HARD_MAX_BYTES - GOVERNANCE_RPC_SAFETY_MARGIN_BYTES;
    let budget = requested_byte_budget
        .unwrap_or(GOVERNANCE_RPC_TARGET_PAGE_BYTES)
        .clamp(4 * 1024, hard_cap);

    // Flatten baselines into atomic chunkable entries (splitting any single oversized metric by label/values).
    let mut baseline_items: Vec<MetricBaselinePageEntry> = Vec::new();
    for ((scope_id, metric), summary) in baselines {
        let single = MetricBaselinePageEntry {
            scope_id,
            metric: metric.clone(),
            summary,
        };
        let encoded_len = serde_json::to_vec(&single).map_or(usize::MAX, |v| v.len());
        if encoded_len + 512 <= budget {
            baseline_items.push(single);
        } else {
            // Split label_values across smaller chunks; ONLY the first chunk carries baseline_series_count.
            let mut remaining_count = single.summary.baseline_series_count;
            let mut cur_map: BTreeMap<String, BaselineLabelValues> = BTreeMap::new();
            let mut cur_est = 128usize;
            for (lname, lv) in single.summary.label_values {
                let mut val_iter = lv.values.into_iter().peekable();
                let mut series_with_lbl = lv.series_with_label;
                while val_iter.peek().is_some() || series_with_lbl > 0 {
                    let mut chunk_vals = BTreeSet::new();
                    while let Some(v) = val_iter.peek() {
                        let v_est = v.len() * 4 + 16;
                        if !chunk_vals.is_empty() && cur_est + v_est + lname.len() + 64 > budget / 2
                        {
                            break;
                        }
                        if let Some(val) = val_iter.next() {
                            cur_est += val.len() * 4 + 16;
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
                    if val_iter.peek().is_some() || cur_est >= budget / 2 {
                        baseline_items.push(MetricBaselinePageEntry {
                            scope_id,
                            metric: metric.clone(),
                            summary: MetricBaselineSummary {
                                baseline_series_count: remaining_count,
                                label_values: std::mem::take(&mut cur_map),
                            },
                        });
                        remaining_count = 0;
                        cur_est = 128;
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
    }

    // Reserve base metadata on Page 0; strip active_schemas/churn_scopes into continuation pages if needed.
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

    let fits_budget = |snap: &NodeGovernanceSnapshot| -> Result<bool, String> {
        let len = serde_json::to_vec(snap)
            .map_err(|e| format!("encode governance page: {e}"))?
            .len();
        // Reserve 256 bytes for `next_cursor` serialization overhead.
        Ok(len.saturating_add(256) <= budget)
    };

    let mut pages: Vec<NodeGovernanceSnapshot> = vec![base_summary];
    if !fits_budget(&pages[0])? {
        return Err("governance base summary exceeds page byte budget".to_owned());
    }

    // Pack active_schemas
    for item in extra_active_schemas {
        let cur = pages.last_mut().expect("non-empty pages");
        cur.active_schemas.push(item);
        if !fits_budget(cur)? {
            let popped = cur.active_schemas.pop().expect("pushed item");
            let mut next = make_continuation();
            next.active_schemas.push(popped);
            if !fits_budget(&next)? {
                return Err("single active_schema entry exceeds page byte budget".to_owned());
            }
            pages.push(next);
        }
    }

    // Pack churn_scopes
    for item in extra_churn_scopes {
        let cur = pages.last_mut().expect("non-empty pages");
        cur.churn_scopes.push(item);
        if !fits_budget(cur)? {
            let popped = cur.churn_scopes.pop().expect("pushed item");
            let mut next = make_continuation();
            next.churn_scopes.push(popped);
            if !fits_budget(&next)? {
                return Err("single churn_scope entry exceeds page byte budget".to_owned());
            }
            pages.push(next);
        }
    }

    // Pack exact baseline entries
    for item in baseline_items {
        let cur = pages.last_mut().expect("non-empty pages");
        cur.exact_baseline_page
            .get_or_insert_with(Vec::new)
            .push(item);
        if !fits_budget(cur)? {
            let popped = cur
                .exact_baseline_page
                .as_mut()
                .and_then(Vec::pop)
                .expect("pushed baseline");
            if cur.exact_baseline_page.as_ref().is_some_and(Vec::is_empty) {
                cur.exact_baseline_page = None;
            }
            let mut next = make_continuation();
            next.exact_baseline_page = Some(vec![popped]);
            if !fits_budget(&next)? {
                return Err("single baseline entry exceeds page byte budget".to_owned());
            }
            pages.push(next);
        }
    }

    // Pack exact created label tuples
    for item in created {
        let cur = pages.last_mut().expect("non-empty pages");
        cur.exact_created_page
            .get_or_insert_with(Vec::new)
            .push(item);
        if !fits_budget(cur)? {
            let popped = cur
                .exact_created_page
                .as_mut()
                .and_then(Vec::pop)
                .expect("pushed created tuple");
            if cur.exact_created_page.as_ref().is_some_and(Vec::is_empty) {
                cur.exact_created_page = None;
            }
            let mut next = make_continuation();
            next.exact_created_page = Some(vec![popped]);
            if !fits_budget(&next)? {
                return Err("single created series tuple exceeds page byte budget".to_owned());
            }
            pages.push(next);
        }
    }

    let total_pages = pages.len();
    for (idx, page) in pages.iter_mut().enumerate() {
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
    }
    Ok(pages)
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

    let effective_start_ms = if any_missing_node {
        cut_ms
    } else {
        continuous_since_ms.map_or(cut_ms, |c| bucket_start_ms.max(c))
    };
    let covered_seconds = if any_missing_node || effective_start_ms >= cut_ms {
        0
    } else {
        ((cut_ms.saturating_sub(effective_start_ms)) / 1000)
            .min(window_secs as i64)
            .max(0) as u64
    };
    let coverage_ratio =
        round3((covered_seconds as f64 / window_secs.max(1) as f64).clamp(0.0, 1.0));

    let mut budget_incomplete_scopes: BTreeSet<u32> = BTreeSet::new();
    let mut merged_baselines: BTreeMap<(u32, String), MetricBaselineSummary> = BTreeMap::new();
    let mut created_by_metric: BTreeMap<(u32, String), Vec<SeriesLabelTuple>> = BTreeMap::new();

    if all_v2 {
        for snap in snapshots {
            if let Some(inc) = &snap.exact_incomplete_scopes {
                budget_incomplete_scopes.extend(inc.iter().copied());
            }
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
    }

    let window_complete = !report.partial
        && all_v2
        && !any_missing_node
        && effective_start_ms <= bucket_start_ms
        && covered_seconds >= window_secs;
    let baseline_complete_global = !report.partial
        && all_v2
        && !any_missing_node
        && continuous_since_ms.is_some_and(|c| c <= bucket_start_ms)
        && budget_incomplete_scopes.is_empty();

    let coverage = GovernanceCoverage {
        requested_window_seconds: window_secs,
        bucket_start_ms,
        effective_start_ms,
        as_of_ms: cut_ms,
        continuous_since_ms,
        covered_seconds,
        coverage_ratio,
        window_complete,
        baseline_complete: baseline_complete_global,
    };

    if !all_v2 {
        return (None, coverage);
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
        // When a brand-new cluster has 0 pre-existing baseline series AND started cleanly
        // with no missing nodes/overflow (every primary started empty), treat as Initial;
        // if history before `bucket_start_ms` is unknown because a node restarted with existing
        // disk state or a peer is missing, `scope_complete` is false -> Incomplete (no D-1!).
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
        let effective_start_ms = if partial {
            as_of_ms
        } else {
            continuous_since_ms.map_or(bucket_start_ms, |c| bucket_start_ms.max(c))
        };
        let covered_seconds = if partial || effective_start_ms >= as_of_ms {
            0
        } else {
            ((as_of_ms.saturating_sub(effective_start_ms)) / 1000)
                .min(window_secs as i64)
                .max(0) as u64
        };
        let coverage_ratio =
            round3((covered_seconds as f64 / window_secs.max(1) as f64).clamp(0.0, 1.0));
        let window_complete =
            !partial && effective_start_ms <= bucket_start_ms && covered_seconds >= window_secs;
        let baseline_complete = !partial
            && continuous_since_ms.is_some_and(|c| c <= bucket_start_ms)
            && exact_attribution.is_some();
        GovernanceCoverage {
            requested_window_seconds: window_secs,
            bucket_start_ms,
            effective_start_ms,
            as_of_ms,
            continuous_since_ms,
            covered_seconds,
            coverage_ratio,
            window_complete,
            baseline_complete,
        }
    });

    let mut data = serde_json::Map::new();
    data.insert("enabled".to_owned(), json!(enabled));
    data.insert("window_seconds".to_owned(), json!(window_secs));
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
}

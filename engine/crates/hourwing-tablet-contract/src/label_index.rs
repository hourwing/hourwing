// SPDX-License-Identifier: Apache-2.0
//! Inverted label index of one tablet's [`ReplicaSeriesDirectory`](crate::ReplicaSeriesDirectory).
//!
//! The index maps `(scope, label name, label value)` to the series carrying that label. Series
//! are numbered in insertion order inside each generation. The mapping and postings
//! are published under one lock. Only durable IDs can escape a generation, even
//! when a queued insert, another scope or a retry gets the same ordinal.
//! A value carried by a single series costs its
//! bytes and about 14 more. Two to four ordinals share an inline slot. Short lists
//! of nearby ordinals use 16-bit offsets before growing into a Roaring bitmap.
//!
//! Every clone of a directory shares the eager index. It can therefore hold series
//! that one clone never published, or the labels a discarded staged write gave to a series ID.
//! A lookup returns candidates: every series of the directory whose labels satisfy the terms, and
//! possibly others. Callers check each candidate's labels in the directory they read.
//!
//! While space remains, inserts racing a reader queue under the same budget and fold
//! into the index on a later insert. Readers include queued series of their scope.
//! Under cache pressure a mostly unique label can discard its strings and keep
//! a fingerprint index for positive equality terms. Collisions widen candidates.

use crate::ids::{ScopeId, SeriesId};
use crate::label_cache::LabelCache;
use crate::series::CanonicalLabel;
use hashbrown::{HashMap, HashTable};
use roaring::RoaringBitmap;
use std::fmt;
use std::hash::BuildHasher;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, TryLockError};

mod pages;
pub use pages::{
    label_page_build_stats, label_page_query_stats, LabelPageBuildStats, LabelPagePlan,
    LabelPageQueryStats, LabelPlanCost, PreparedLabelPage, MAX_LABEL_RUNS,
};
#[cfg(test)]
mod w1b_s52_tests;

/// Queued inserts beyond this count wait for the readers instead of growing the queue.
const MAX_QUEUED: usize = 1 << 16;
/// A posting holds one ordinal or, with this bit set, a repeated posting's slot.
const MANY: u32 = 1 << 31;
/// One Roaring container per posting. Any two ordinals in a generation
/// also fit the distance encoding of a short posting.
const GENERATION_ROWS: usize = 1 << 16;
/// Candidate sets below this size are not narrowed further by testing every value of a label.
const PREDICATE_FLOOR: u64 = 64;
/// Keep small dictionaries (including most grouping labels) fully searchable.
const MIN_COMPACT_VALUES: usize = 512;

/// Accepts or rejects one label value, for example a compiled regular expression.
pub trait ValuePredicate {
    fn accepts(&self, value: &[u8]) -> bool;
}

/// The values a [`LabelTerm::Require`] term selects.
pub enum ValueSelector<'a> {
    Exact(&'a [u8]),
    AnyOf(&'a [Vec<u8>]),
    /// Every indexed value the predicate accepts, tested once per distinct value.
    Matching(&'a dyn ValuePredicate),
}

/// One conjunct of a clause. A clause needs a `Require` term to restrict its candidates.
pub enum LabelTerm<'a> {
    /// Candidates carry label `name` with a selected value.
    Require {
        name: &'a [u8],
        values: ValueSelector<'a>,
    },
    /// Candidates do not carry `name = value`.
    Exclude { name: &'a [u8], value: &'a [u8] },
}

impl LabelTerm<'_> {
    pub fn restricts(&self) -> bool {
        matches!(self, Self::Require { .. })
    }
}

/// Size of one index, for metrics and benchmarks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LabelIndexStats {
    pub series: u64,
    /// Physical lists summed across generations. Compacted values can share a list.
    pub postings: u64,
    /// `(series, label)` entries.
    pub entries: u64,
    /// Estimated heap footprint (`active_heap_bytes + sealed_heap_bytes + meta_heap_bytes`).
    pub heap_bytes: u64,
    /// Heap bytes owned by the mutable active generation.
    pub active_heap_bytes: u64,
    /// Heap bytes owned by immutable sealed generations waiting to be paged.
    pub sealed_heap_bytes: u64,
    /// Heap bytes owned by paged image metadata/filters/columns and sealed header vec.
    pub meta_heap_bytes: u64,
    /// Number of sealed in-memory generations queued for paging.
    pub sealed_generations: u64,
    /// Age in milliseconds of the oldest queued sealed generation.
    pub max_sealed_wait_ms: u64,
    /// Subset of series served from immutable scratch pages.
    pub paged_series: u64,
    /// Logical file lengths, independent of OS page residency.
    pub page_bytes: u64,
    /// Number of resident paged-label image descriptors (bounded by `MAX_LABEL_RUNS` per tablet).
    pub paged_images: u64,
}

impl std::ops::AddAssign for LabelIndexStats {
    fn add_assign(&mut self, other: Self) {
        self.series += other.series;
        self.postings += other.postings;
        self.entries += other.entries;
        self.heap_bytes += other.heap_bytes;
        self.active_heap_bytes += other.active_heap_bytes;
        self.sealed_heap_bytes += other.sealed_heap_bytes;
        self.meta_heap_bytes += other.meta_heap_bytes;
        self.sealed_generations += other.sealed_generations;
        self.max_sealed_wait_ms = self.max_sealed_wait_ms.max(other.max_sealed_wait_ms);
        self.paged_series += other.paged_series;
        self.page_bytes += other.page_bytes;
        self.paged_images += other.paged_images;
    }
}

#[derive(Default)]
pub struct LabelIndex {
    state: RwLock<Generations>,
    queued: Mutex<Vec<QueuedSeries>>,
    // Permanent once set. Readers still use the state lock for publication.
    demoted: AtomicBool,
    pub(crate) cache: Option<Arc<LabelCache>>,
}

struct IndexCharge {
    cache: Arc<LabelCache>,
    bytes: usize,
    /// Portion of the reservation backed by resident buffers.
    measured: usize,
}

impl IndexCharge {
    fn empty(cache: Arc<LabelCache>) -> Self {
        Self {
            cache,
            bytes: 0,
            measured: 0,
        }
    }

    fn queued(cache: &Arc<LabelCache>, labels: &[CanonicalLabel], slots: usize) -> Option<Self> {
        let bytes = labels
            .iter()
            .fold(slots * size_of::<QueuedSeries>(), |sum, label| {
                sum.saturating_add(
                    size_of::<CanonicalLabel>() + label.name.len() + label.value.len(),
                )
            });
        cache.resize(0, bytes).then(|| Self {
            cache: cache.clone(),
            bytes,
            measured: bytes,
        })
    }

    fn resize(&mut self, bytes: usize, measured: usize) -> bool {
        if !self
            .cache
            .resize_index(self.bytes, bytes, self.measured, measured)
        {
            return false;
        }
        self.bytes = bytes;
        self.measured = measured;
        true
    }
}

impl Drop for IndexCharge {
    fn drop(&mut self) {
        self.resize(0, 0);
    }
}

struct QueuedSeries {
    charge: Option<IndexCharge>,
    scope: ScopeId,
    series: SeriesId,
    labels: Vec<CanonicalLabel>,
}

// Store IDs in insertion order. Only the current block can change width.
// Keep its Vec inline so a small tablet needs neither a block directory nor
// a full block's worth of storage.
const IDS_PER_BLOCK: usize = 512;
const NARROW_LOCAL_BITS: u32 = 20;
const NARROW_LOCAL_MASK: u64 = (1 << NARROW_LOCAL_BITS) - 1;
const _: () = assert!(crate::ids::SLOTS_PER_GROUP <= 1 << (u32::BITS - NARROW_LOCAL_BITS));

// SeriesId has a 16-bit slot field and a 48-bit local field. Product slots
// need only 12 bits. Check both fields even for raw IDs supplied by callers.
fn narrow_id(id: SeriesId) -> Option<u32> {
    let slot = u32::from(id.slot().0);
    let local = id.local();
    (slot <= u32::MAX >> NARROW_LOCAL_BITS && local <= NARROW_LOCAL_MASK)
        .then_some((slot << NARROW_LOCAL_BITS) | local as u32)
}

fn expand_id(id: u32) -> SeriesId {
    let slot = u64::from(id >> NARROW_LOCAL_BITS);
    SeriesId((slot << SeriesId::LOCAL_BITS) | (u64::from(id) & NARROW_LOCAL_MASK))
}

enum IdBlock {
    Narrow(Vec<u32>),
    Wide(Vec<SeriesId>),
}

impl Default for IdBlock {
    fn default() -> Self {
        Self::Narrow(Vec::new())
    }
}

impl IdBlock {
    fn len(&self) -> usize {
        match self {
            Self::Narrow(ids) => ids.len(),
            Self::Wide(ids) => ids.len(),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Narrow(ids) => ids.capacity() * size_of::<u32>(),
            Self::Wide(ids) => ids.capacity() * size_of::<SeriesId>(),
        }
    }
}

#[derive(Default)]
struct SeriesIds {
    full: Vec<IdBlock>,
    full_bytes: usize,
    tail: IdBlock,
}

impl SeriesIds {
    fn len(&self) -> usize {
        self.full.len() * IDS_PER_BLOCK + self.tail.len()
    }

    fn heap_bytes(&self) -> usize {
        self.full.capacity() * size_of::<IdBlock>() + self.full_bytes + self.tail.heap_bytes()
    }

    fn get(&self, ordinal: usize) -> Option<SeriesId> {
        let block = ordinal / IDS_PER_BLOCK;
        let ids = if block == self.full.len() {
            &self.tail
        } else {
            self.full.get(block)?
        };
        let offset = ordinal % IDS_PER_BLOCK;
        match ids {
            IdBlock::Narrow(ids) => ids.get(offset).copied().map(expand_id),
            IdBlock::Wide(ids) => ids.get(offset).copied(),
        }
    }

    fn wide_capacity(len: usize) -> usize {
        (len + 1).next_power_of_two().max(4)
    }

    // Additional reservation and whether to reconcile immediately after the
    // append. Normal Vec growth doubles capacity, starting with four elements.
    fn append_cost(&self, id: SeriesId) -> (usize, bool) {
        fn growth<T>(items: &Vec<T>) -> usize {
            if items.len() == items.capacity() {
                items.capacity().max(4) * size_of::<T>()
            } else {
                0
            }
        }
        if self.tail.len() == IDS_PER_BLOCK {
            let width = if narrow_id(id).is_some() {
                size_of::<u32>()
            } else {
                size_of::<SeriesId>()
            };
            return (growth(&self.full) + 4 * width, true);
        }
        match &self.tail {
            IdBlock::Narrow(ids) if narrow_id(id).is_none() => {
                // The narrow buffer stays live until the entire copy is ready.
                (Self::wide_capacity(ids.len()) * size_of::<SeriesId>(), true)
            }
            IdBlock::Narrow(ids) => (growth(ids), false),
            IdBlock::Wide(ids) => (growth(ids), false),
        }
    }

    fn push(&mut self, id: SeriesId) {
        if self.tail.len() == IDS_PER_BLOCK {
            self.full_bytes += self.tail.heap_bytes();
            self.full.push(std::mem::take(&mut self.tail));
        }
        match &mut self.tail {
            IdBlock::Wide(ids) => ids.push(id),
            IdBlock::Narrow(ids) => {
                if let Some(raw) = narrow_id(id) {
                    ids.push(raw);
                } else {
                    let mut wide = Vec::with_capacity(Self::wide_capacity(ids.len()));
                    wide.extend(ids.iter().copied().map(expand_id));
                    wide.push(id);
                    self.tail = IdBlock::Wide(wide);
                }
            }
        }
    }
}

/// A read guard pins all the mappings until the last ordinal has been
/// translated. A directory snapshot needs no pin after it has stable IDs.
#[derive(Default)]
struct Generations {
    active: IndexState,
    sealed: Vec<Arc<IndexState>>,
    pages: Option<Arc<pages::Pages>>,
    headers: Option<IndexCharge>,
    /// A sealed dictionary may have been built before shared pressure rose.
    next_compaction: usize,
    rollover_rows: Option<usize>,
    /// Deterministic per-tablet phase (0..8) used once on generation 2 so
    /// equal-rate replicas do not hit the 6->1 merge boundary synchronously.
    stagger_phase: Option<u8>,
    /// Count of generations sealed since this index was created.
    generations_sealed: u64,
}

impl Generations {
    fn iter(&self) -> impl Iterator<Item = &IndexState> + Clone {
        self.sealed
            .iter()
            .map(Arc::as_ref)
            .chain(std::iter::once(&self.active))
    }

    #[inline]
    fn effective_rollover_rows(&self) -> usize {
        let base = self.rollover_rows.unwrap_or(GENERATION_ROWS);
        // Keep generation 0 at full width (8,192+) so 1x small corpora never
        // fragment prematurely; stagger generation 1 once by stable tablet hash,
        // then resume full width on generation 2+.
        if self.generations_sealed == 1 && base >= 8192 {
            if let Some(phase) = self.stagger_phase {
                let weight = 8 + usize::from(phase % 8);
                return (base * weight / 16).max(base / 2);
            }
        }
        base
    }

    fn seal(&mut self) -> Option<()> {
        // Reconcile the last row's reservation before admitting the next
        // generation. Old postings and their ID tables stay charged.
        // The immutable source may outlive publication. Its charge travels
        // with the Arc until the last builder or snapshot releases it.
        let hasher = self.active.hasher;
        self.active.slot_bounds.shrink_to_fit();
        self.active.nested_bytes += (size_of::<IndexState>() + 2 * size_of::<usize>()) as u64;
        self.active.settle(true).then_some(())?;
        let next = self
            .active
            .charge
            .as_ref()
            .map(|charge| IndexCharge::empty(charge.cache.clone()));
        if self.sealed.len() == self.sealed.capacity() {
            let old = self.sealed.capacity();
            let extra = old.max(1);
            if let Some(next) = &next {
                let headers = self
                    .headers
                    .get_or_insert_with(|| IndexCharge::empty(next.cache.clone()));
                // A realloc can hold both arrays at once.
                let peak = (old.checked_mul(2)?.checked_add(extra)?)
                    .checked_mul(size_of::<Arc<IndexState>>())?;
                headers.resize(peak, headers.measured).then_some(())?;
            }
            self.sealed.try_reserve_exact(extra).ok()?;
            if let Some(headers) = &mut self.headers {
                let bytes = self.sealed.capacity() * size_of::<Arc<IndexState>>();
                headers.resize(bytes, bytes).then_some(())?;
            }
        }
        self.active.sealed_at = Some(std::time::Instant::now());
        self.sealed.push(Arc::new(std::mem::take(&mut self.active)));
        self.generations_sealed = self.generations_sealed.saturating_add(1);
        self.active.charge = next;
        self.active.hasher = hasher;
        Some(())
    }

    fn insert_series(
        &mut self,
        scope: ScopeId,
        series: SeriesId,
        labels: &[CanonicalLabel],
    ) -> bool {
        self.insert_series_with(scope, series, |active| {
            active.insert_series(scope, series, labels)
        })
    }

    fn insert_series_pairs(
        &mut self,
        scope: ScopeId,
        series: SeriesId,
        pairs: &[(&[u8], &[u8])],
    ) -> bool {
        self.insert_series_with(scope, series, |active| {
            active.insert_series_pairs(scope, series, pairs)
        })
    }

    fn insert_series_with(
        &mut self,
        _scope: ScopeId,
        _series: SeriesId,
        insert_active: impl FnOnce(&mut IndexState) -> bool,
    ) -> bool {
        let rows = self.effective_rollover_rows();
        if self.active.series.len() >= rows && self.seal().is_none() {
            self.active.demote();
        }
        // As with the active generation, check pressure at block boundaries.
        // Repack at most one older generation per check. Its ordinal mapping
        // is immutable, and no reader can see an intermediate dictionary.
        if self.next_compaction < self.sealed.len()
            && self.active.series.len() % IDS_PER_BLOCK == 0
            && self
                .active
                .charge
                .as_ref()
                .is_some_and(|c| c.cache.under_pressure())
        {
            if let Some(generation) = Arc::get_mut(&mut self.sealed[self.next_compaction]) {
                if generation.compact_to_fit(0).is_none() {
                    self.active.demote();
                }
                self.next_compaction += 1;
            }
        }
        if insert_active(&mut self.active) {
            return true;
        }
        // An eager index is only usable if it covers every generation.
        self.sealed = Vec::new();
        self.pages = None;
        self.headers = None;
        false
    }

    fn stats(&self) -> LabelIndexStats {
        let mut stats = self.active.stats();
        stats.active_heap_bytes = stats.heap_bytes;
        let vec_header_bytes = (self.sealed.capacity() * size_of::<Arc<IndexState>>()) as u64;
        stats.heap_bytes += vec_header_bytes;
        stats.meta_heap_bytes += vec_header_bytes;
        if let Some(pages) = &self.pages {
            stats += pages.stats();
        }
        let mut sealed_heap = 0u64;
        let mut max_wait_ms = 0u64;
        for generation in &self.sealed {
            let g_stats = generation.stats();
            sealed_heap += g_stats.heap_bytes;
            if let Some(at) = generation.sealed_at {
                let wait_ms = u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX);
                max_wait_ms = max_wait_ms.max(wait_ms);
            }
            stats += g_stats;
        }
        stats.sealed_heap_bytes = sealed_heap;
        stats.sealed_generations = self.sealed.len() as u64;
        stats.max_sealed_wait_ms = max_wait_ms;
        stats
    }
}

/// All ordinal-bearing structures belong to this one generation.
#[derive(Default)]
struct IndexState {
    charge: Option<IndexCharge>,
    /// Insertion ordinal to series ID.
    series: SeriesIds,
    /// Per-slot `[min_local, max_local]` zone map for O(1) generation pruning.
    slot_bounds: crate::parts::SlotLocalBounds,
    scopes: HashMap<ScopeId, ScopeIndex>,
    repeated: Vec<RepeatedPosting>,
    /// Allocations inside scopes and bitmaps. Updated only for touched columns.
    nested_bytes: u64,
    /// A fresh distinct value can make an exact column eligible for compaction.
    may_compact: bool,
    hasher: foldhash::fast::RandomState,
    postings: u64,
    entries: u64,
    /// Monotonic timestamp set when this generation seals for paging.
    sealed_at: Option<std::time::Instant>,
    /// An ordinal, offset or allocation exceeded its limit. Lookups no longer restrict.
    overflowed: bool,
}

#[derive(Default)]
struct ScopeIndex {
    names: Vec<(Box<[u8]>, LabelValues)>,
    by_name: HashTable<u32>,
    /// `(name, value)` positions of the previous series' labels. Series inserted together
    /// usually share most labels, so these are compared before hashing.
    last: Vec<(u32, u32)>,
}

impl ScopeIndex {
    fn buffer_bytes(&self) -> u64 {
        (self.names.capacity() * size_of::<(Box<[u8]>, LabelValues)>()
            + self.last.capacity() * size_of::<(u32, u32)>()
            + self.by_name.allocation_size()) as u64
    }

    fn find_name(&self, hasher: &impl BuildHasher, name: &[u8]) -> Option<u32> {
        self.by_name
            .find(hasher.hash_one(name), |&at| {
                &*self.names[at as usize].0 == name
            })
            .copied()
    }

    fn values(&self, hasher: &impl BuildHasher, name: &[u8]) -> Option<&LabelValues> {
        self.find_name(hasher, name)
            .map(|at| &self.names[at as usize].1)
    }
}

enum LabelValues {
    Exact(Dictionary),
    /// (value fingerprint, posting). Multiple original postings can have
    /// the same fingerprint. All must be visited on every positive lookup.
    Compact(HashTable<(u32, u32)>),
}

/// Distinct values of one label name, numbered in first-seen order.
#[derive(Default)]
struct Dictionary {
    bytes: Vec<u8>,
    /// End offset of each value in `bytes`.
    ends: Vec<u32>,
    postings: Vec<u32>,
    by_hash: HashTable<u32>,
    repeats: usize,
}

fn value_at<'a>(bytes: &'a [u8], ends: &[u32], id: u32) -> &'a [u8] {
    let id = id as usize;
    let start = if id == 0 { 0 } else { ends[id - 1] as usize };
    &bytes[start..ends[id] as usize]
}

impl Dictionary {
    fn can_compact(&self) -> bool {
        self.ends.len() >= MIN_COMPACT_VALUES && self.repeats <= self.ends.len()
    }

    fn heap_bytes(&self) -> u64 {
        (self.bytes.capacity()
            + (self.ends.capacity() + self.postings.capacity()) * size_of::<u32>()
            + self.by_hash.allocation_size()) as u64
    }

    fn value(&self, id: u32) -> &[u8] {
        value_at(&self.bytes, &self.ends, id)
    }

    fn find(&self, hash: u64, value: &[u8]) -> Option<u32> {
        self.by_hash
            .find(hash, |&id| value_at(&self.bytes, &self.ends, id) == value)
            .copied()
    }

    fn insert(
        &mut self,
        hasher: &impl BuildHasher,
        value: &[u8],
        last: Option<u32>,
        ordinal: u32,
    ) -> Option<(u32, bool)> {
        if let Some(v) = last.filter(|&v| self.value(v) == value) {
            return Some((v, false));
        }
        let hash = hasher.hash_one(value);
        if let Some(v) = self.find(hash, value) {
            return Some((v, false));
        }
        let end = u32::try_from(self.bytes.len().checked_add(value.len())?).ok()?;
        self.bytes.extend_from_slice(value);
        self.ends.push(end);
        let v = self.postings.len() as u32;
        self.postings.push(ordinal);
        self.by_hash.insert_unique(hash, v, |&id| {
            hasher.hash_one(value_at(&self.bytes, &self.ends, id))
        });
        Some((v, true))
    }
}

fn fingerprint(hasher: &impl BuildHasher, value: &[u8]) -> u32 {
    hasher.hash_one(value) as u32
}

/// Keep the same slot across promotion, including when a dictionary is compacted.
/// MANY cannot be an ordinal, so unused positions need no separate length field.
enum RepeatedPosting {
    Inline([u32; 4]),
    Packed {
        base: u32,
        offsets: Vec<u16>,
    },
    Bitmap {
        bits: RoaringBitmap,
        capacity: BitmapCapacity,
    },
}

// A pod often contributes only a handful of series on one tablet. Avoid
// allocating Roaring's initial four container headers for each such value.
// Bound the replay work of a promotion, even for very dense labels.
const FIRST_PACKED: usize = 8;
const MAX_PACKED: usize = 128;

fn packed_ordinals(base: u32, offsets: &[u16]) -> impl Iterator<Item = u32> + '_ {
    offsets.iter().map(move |&offset| base + u32::from(offset))
}

fn fits_packed(base: u32, len: usize, ordinal: u32) -> bool {
    len < MAX_PACKED && ordinal - base <= u32::from(u16::MAX)
}

#[derive(Default)]
struct BitmapGrowth {
    allocated: u64,
    pending_bytes: usize,
    promotions: Vec<usize>,
    // Once the slot vector is full, keep only the first ordinal of each
    // new pair until the whole row is admitted. Slot numbers stay stable.
    new_slots: Vec<u32>,
}

fn inline_ordinals(ids: &[u32; 4]) -> &[u32] {
    let len = 2 + usize::from(ids[2] != MANY) + usize::from(ids[3] != MANY);
    &ids[..len]
}

impl RepeatedPosting {
    fn promotion_cost(&self, ordinal: u32) -> Option<usize> {
        match self {
            Self::Inline(ids) => {
                if ids[3] == MANY || ids[3] == ordinal {
                    return None;
                }
                if fits_packed(ids[0], ids.len(), ordinal) {
                    return Some(FIRST_PACKED * size_of::<u16>());
                }
                Some(BitmapCapacity::cost(ids.iter().copied().chain([ordinal])))
            }
            Self::Packed { base, offsets } => {
                if offsets
                    .last()
                    .is_some_and(|&last| *base + u32::from(last) == ordinal)
                {
                    return None;
                }
                if fits_packed(*base, offsets.len(), ordinal) {
                    return (offsets.len() == offsets.capacity())
                        .then_some(offsets.len() * size_of::<u16>());
                }
                // The old offsets stay live while building the bitmap. Reserve
                // the entire new allocation, then settle against net growth.
                Some(BitmapCapacity::cost(
                    packed_ordinals(*base, offsets).chain([ordinal]),
                ))
            }
            Self::Bitmap { capacity, .. } => {
                // Copy only the three counters. The same accounting code
                // predicts a new container or an array capacity jump.
                let mut estimate = *capacity;
                let bytes = estimate.account_insert(ordinal) as usize;
                (bytes != 0).then_some(bytes)
            }
        }
    }

    /// Return only the growth outside the slot vector. Ordinals are nondecreasing.
    fn insert(&mut self, ordinal: u32) -> u64 {
        let (next, growth) = match self {
            Self::Inline(ids) => {
                let len = inline_ordinals(ids).len();
                if ids[len - 1] == ordinal {
                    return 0;
                }
                if len < ids.len() {
                    ids[len] = ordinal;
                    return 0;
                }
                let base = ids[0];
                if fits_packed(base, len, ordinal) {
                    let mut offsets = Vec::with_capacity(FIRST_PACKED);
                    offsets.extend(
                        ids.iter()
                            .copied()
                            .chain([ordinal])
                            .map(|id| (id - base) as u16),
                    );
                    let bytes = offsets.capacity() * size_of::<u16>();
                    (Self::Packed { base, offsets }, bytes as u64)
                } else {
                    Self::bitmap(ids.iter().copied().chain([ordinal]))
                }
            }
            Self::Packed { base, offsets } => {
                let delta = ordinal - *base;
                if offsets.last().copied().map(u32::from) == Some(delta) {
                    return 0;
                }
                let old = offsets.capacity();
                if fits_packed(*base, offsets.len(), ordinal) {
                    if offsets.len() == old {
                        offsets.reserve_exact(old);
                    }
                    offsets.push(delta as u16);
                    return ((offsets.capacity() - old) * size_of::<u16>()) as u64;
                }
                let (bitmap, bytes) =
                    Self::bitmap(packed_ordinals(*base, offsets).chain([ordinal]));
                (bitmap, bytes - (old * size_of::<u16>()) as u64)
            }
            Self::Bitmap { bits, capacity } => return capacity.insert(bits, ordinal),
        };
        *self = next;
        growth
    }

    fn bitmap(ids: impl Iterator<Item = u32>) -> (Self, u64) {
        let mut bits = RoaringBitmap::new();
        let mut capacity = BitmapCapacity::default();
        let bytes = ids.map(|id| capacity.insert(&mut bits, id)).sum();
        (Self::Bitmap { bits, capacity }, bytes)
    }
}

/// Ordinals arrive in increasing order. Only the last 16-bit Roaring
/// container can grow, so accounting never has to walk earlier containers.
#[derive(Clone, Copy, Default)]
struct BitmapCapacity {
    containers: u16,
    last_key: u16,
    last_len: u16,
}

impl BitmapCapacity {
    fn cost(ids: impl Iterator<Item = u32>) -> usize {
        let mut estimate = Self::default();
        ids.map(|id| estimate.account_insert(id) as usize).sum()
    }

    fn insert(&mut self, bits: &mut RoaringBitmap, ordinal: u32) -> u64 {
        if !bits.insert(ordinal) {
            return 0;
        }
        self.account_insert(ordinal)
    }

    // Also used to size a promotion before allocating any Roaring containers.
    fn account_insert(&mut self, ordinal: u32) -> u64 {
        let key = (ordinal >> 16) as u16;
        if self.last_len == 0 || self.last_key != key {
            self.last_key = key;
            self.last_len = 1;
            // Ordinals are below MANY, hence at most 32768 containers.
            // Allow 40 bytes per header in the geometrically growing Vec.
            let previous = self.containers;
            self.containers += 1;
            let extra = match previous {
                0 => 4,
                n if n >= 4 && n.is_power_of_two() => n,
                _ => 0,
            };
            return u64::from(extra) * 40 + 4 * 2;
        }
        // Roaring 0.10 doubles its u16 array up to 4096 values. Beyond
        // that the fixed 8192-byte bitset needs no additional reservation.
        let len = self.last_len;
        if len == 4096 {
            return 0;
        }
        self.last_len += 1;
        if len >= 4 && len.is_power_of_two() {
            u64::from(len) * 2
        } else {
            0
        }
    }
}

impl LabelValues {
    /// Return the last-value hint and whether a posting was created. Only
    /// exact dictionaries consume the hint, including across a mode change.
    fn insert(
        &mut self,
        hasher: &impl BuildHasher,
        value: &[u8],
        last: Option<u32>,
        ordinal: u32,
        repeated: &mut Vec<RepeatedPosting>,
        growth: &mut BitmapGrowth,
    ) -> Option<(u32, bool)> {
        let (hint, raw) = match self {
            Self::Exact(dict) => {
                let (v, fresh) = dict.insert(hasher, value, last, ordinal)?;
                if fresh {
                    return Some((v, true));
                }
                dict.repeats += 1;
                (v, &mut dict.postings[v as usize])
            }
            Self::Compact(table) => {
                let key = fingerprint(hasher, value);
                let hash = hasher.hash_one(key);
                let Some(row) = table.find_mut(hash, |row| row.0 == key) else {
                    table.insert_unique(hash, (key, ordinal), |row| hasher.hash_one(row.0));
                    return Some((0, true));
                };
                (0, &mut row.1)
            }
        };
        if *raw & MANY != 0 {
            let at = (*raw & !MANY) as usize;
            let Some(posting) = repeated.get_mut(at) else {
                // The same pair occurred twice in this row. Its pending
                // slot already includes this ordinal.
                growth.new_slots.get(at - repeated.len())?;
                return Some((hint, false));
            };
            if let Some(cost) = posting.promotion_cost(ordinal) {
                growth.pending_bytes = growth.pending_bytes.saturating_add(cost);
                growth.promotions.push(at);
            } else {
                growth.allocated += posting.insert(ordinal);
            }
        } else if *raw != ordinal {
            let next = repeated.len().checked_add(growth.new_slots.len())?;
            let at = u32::try_from(next).ok().filter(|&at| at < MANY)?;
            if repeated.len() == repeated.capacity() {
                growth.new_slots.push(*raw);
            } else {
                repeated.push(RepeatedPosting::Inline([*raw, ordinal, MANY, MANY]));
            }
            *raw = MANY | at;
        }
        Some((hint, false))
    }

    /// On allocation failure the caller discards the entire eager index
    /// before releasing the write lock.
    fn compact(&mut self, hasher: &impl BuildHasher, heap: &mut u64) -> Option<()> {
        let Self::Exact(dict) = self else {
            return Some(());
        };
        if !dict.can_compact() {
            return Some(());
        }

        let before = dict.heap_bytes();
        // Reuse the offsets as scratch. Release the old hash table and string
        // buffer before reserving the new table. Posting slots stay valid.
        let Dictionary {
            bytes,
            mut ends,
            postings,
            by_hash,
            ..
        } = std::mem::take(dict);
        drop(by_hash);
        let mut start = 0;
        for offset in &mut ends {
            let end = *offset as usize;
            *offset = fingerprint(hasher, &bytes[start..end]);
            start = end;
        }
        drop(bytes);
        let mut table = HashTable::<(u32, u32)>::new();
        table
            .try_reserve(ends.len(), |row| hasher.hash_one(row.0))
            .ok()?;
        for (key, raw) in ends.into_iter().zip(postings) {
            table.insert_unique(hasher.hash_one(key), (key, raw), |row| {
                hasher.hash_one(row.0)
            });
        }
        *self = Self::Compact(table);
        *heap = *heap - before + self.heap_bytes();
        Some(())
    }

    fn heap_bytes(&self) -> u64 {
        match self {
            Self::Exact(dict) => dict.heap_bytes(),
            Self::Compact(table) => table.allocation_size() as u64,
        }
    }
}

#[derive(Clone, Copy)]
enum Posting<'a> {
    One(u32),
    Few(&'a [u32; 4]),
    Packed(u32, &'a [u16]),
    Many(&'a RoaringBitmap),
}

impl Posting<'_> {
    fn visit(self, mut add: impl FnMut(u32)) {
        match self {
            Self::One(ordinal) => add(ordinal),
            Self::Few(ids) => inline_ordinals(ids).iter().copied().for_each(add),
            Self::Packed(base, offsets) => packed_ordinals(base, offsets).for_each(add),
            Self::Many(bits) => bits.iter().for_each(add),
        }
    }

    fn contains(self, ordinal: u32) -> bool {
        match self {
            Self::One(single) => single == ordinal,
            Self::Few(ids) => inline_ordinals(ids).contains(&ordinal),
            Self::Packed(base, offsets) => ordinal
                .checked_sub(base)
                .and_then(|delta| u16::try_from(delta).ok())
                .is_some_and(|delta| offsets.binary_search(&delta).is_ok()),
            Self::Many(bits) => bits.contains(ordinal),
        }
    }

    fn len(self) -> u64 {
        match self {
            Self::One(_) => 1,
            Self::Few(ids) => inline_ordinals(ids).len() as u64,
            Self::Packed(_, offsets) => offsets.len() as u64,
            Self::Many(bitmap) => bitmap.len(),
        }
    }

    fn add_to(self, out: &mut RoaringBitmap) {
        match self {
            Self::One(ordinal) => {
                out.insert(ordinal);
            }
            Self::Few(ids) => {
                for &ordinal in inline_ordinals(ids) {
                    out.insert(ordinal);
                }
            }
            Self::Packed(base, offsets) => out.extend(packed_ordinals(base, offsets)),
            Self::Many(bitmap) => *out |= bitmap,
        }
    }

    fn remove_from(self, out: &mut RoaringBitmap) {
        match self {
            Self::One(ordinal) => {
                out.remove(ordinal);
            }
            Self::Few(ids) => {
                for &ordinal in inline_ordinals(ids) {
                    out.remove(ordinal);
                }
            }
            Self::Packed(base, offsets) => {
                for id in packed_ordinals(base, offsets) {
                    out.remove(id);
                }
            }
            Self::Many(bitmap) => *out -= bitmap,
        }
    }
}

impl IndexState {
    fn heap_bytes(&self) -> usize {
        self.series.heap_bytes()
            + self.slot_bounds.heap_bytes()
            + self.repeated.capacity() * size_of::<RepeatedPosting>()
            + self.scopes.allocation_size()
            + self.nested_bytes as usize
    }

    /// A new tenant owns several minimum-sized allocations even for one
    /// short label. Admit these up front, then settle against actual capacities.
    fn first_row_cost(&self, labels: &[CanonicalLabel]) -> usize {
        self.first_row_cost_pairs(
            labels.len(),
            labels.iter().map(|l| (l.name.len(), l.value.len())),
        )
    }

    fn first_row_cost_pairs(
        &self,
        label_count: usize,
        lens: impl Iterator<Item = (usize, usize)>,
    ) -> usize {
        // Vec starts at four entries. Allow up to two hash buckets per
        // name slot and a trailing group of control bytes (hashbrown 0.15).
        let slots = label_count.next_power_of_two().max(4);
        let per_slot = size_of::<(Box<[u8]>, LabelValues)>()
            + size_of::<(u32, u32)>()
            + 2 * (size_of::<u32>() + 1);
        let mut cost = slots.saturating_mul(per_slot).saturating_add(16);
        if self.scopes.len() == self.scopes.capacity() {
            // The first four buckets, or the increase when doubling.
            let initial = 4 * (size_of::<(ScopeId, ScopeIndex)>() + 1) + 16;
            cost = cost.saturating_add(self.scopes.allocation_size().max(initial));
        }
        // Each exact dictionary starts with two u32 vectors, four hash
        // buckets and a byte vector with a minimum capacity of eight.
        let dictionary = 2 * 4 * size_of::<u32>() + 4 * (size_of::<u32>() + 1) + 16;
        lens.fold(cost, |total, (nlen, vlen)| {
            total.saturating_add(dictionary + nlen + vlen.max(8))
        })
    }

    fn reserve(&mut self, cost: usize) -> Option<()> {
        let charge = self.charge.as_mut()?;
        let periodic = self.series.len() % 512 == 0;
        if !periodic && charge.resize(charge.bytes.saturating_add(cost), charge.measured) {
            return Some(());
        }

        // Discard excess precharges in O(1). Only sweep dictionaries at
        // periodic pressure checks or if the reconciled reservation fails.
        if (!periodic || !charge.cache.under_pressure())
            && charge.resize(charge.measured.saturating_add(cost), charge.measured)
        {
            return Some(());
        }
        self.compact_to_fit(cost)
    }

    fn compact_to_fit(&mut self, cost: usize) -> Option<()> {
        if self.may_compact {
            for scope in self.scopes.values_mut() {
                for (_, values) in &mut scope.names {
                    values.compact(&self.hasher, &mut self.nested_bytes)?;
                }
            }
            self.may_compact = false;
        }
        let measured = self.heap_bytes();
        self.charge
            .as_mut()?
            .resize(measured.saturating_add(cost), measured)
            .then_some(())
    }

    // Slot numbers survive dictionary compaction. Reserve slot and bitmap
    // growth together, crediting any space already held for this insert.
    fn reserve_promotions(&mut self, cost: usize) -> Option<()> {
        let required = self.heap_bytes().saturating_add(cost);
        let Some(charge) = &mut self.charge else {
            return Some(());
        };
        if required <= charge.bytes || charge.resize(required, charge.measured) {
            return Some(());
        }
        self.compact_to_fit(cost)
    }

    /// A scope's first row or a capacity jump can cost more than the payload.
    /// Settle it under the write lock even if this is the tablet's last insert.
    fn settle(&mut self, reconcile: bool) -> bool {
        let measured = self.heap_bytes();
        let Some(charge) = &mut self.charge else {
            return true;
        };
        let reserved = if reconcile {
            measured
        } else {
            charge.bytes.max(measured)
        };
        (measured == charge.measured && reserved == charge.bytes)
            || charge.resize(reserved, measured)
            || self.compact_to_fit(0).is_some()
    }

    fn insert_series(
        &mut self,
        scope: ScopeId,
        series: SeriesId,
        labels: &[CanonicalLabel],
    ) -> bool {
        if self.overflowed {
            return false;
        }
        let mut reconcile = false;
        let bounds_before = self.slot_bounds.heap_bytes();
        if self.charge.is_some() {
            let (id_cost, changed_block) = self.series.append_cost(series);
            let bounds_cost = self.slot_bounds.next_growth_bytes(series);
            let first_row = !self.scopes.contains_key(&scope);
            reconcile = first_row || changed_block;
            let cost = if first_row {
                self.first_row_cost(labels)
            } else {
                labels.iter().fold(64usize, |total, label| {
                    total.saturating_add(64 + label.name.len() + label.value.len())
                })
            };
            if self
                .reserve(cost.saturating_add(id_cost).saturating_add(bounds_cost))
                .is_none()
            {
                self.demote();
                return false;
            }
        }
        self.insert(scope, series, pairs(labels));
        reconcile |= self.slot_bounds.heap_bytes() != bounds_before;
        if self.overflowed || !self.settle(reconcile) {
            self.demote();
            return false;
        }
        true
    }

    fn insert_series_pairs(
        &mut self,
        scope: ScopeId,
        series: SeriesId,
        label_pairs: &[(&[u8], &[u8])],
    ) -> bool {
        if self.overflowed {
            return false;
        }
        let mut reconcile = false;
        let bounds_before = self.slot_bounds.heap_bytes();
        if self.charge.is_some() {
            let (id_cost, changed_block) = self.series.append_cost(series);
            let bounds_cost = self.slot_bounds.next_growth_bytes(series);
            let first_row = !self.scopes.contains_key(&scope);
            reconcile = first_row || changed_block;
            let cost = if first_row {
                self.first_row_cost_pairs(
                    label_pairs.len(),
                    label_pairs.iter().map(|(n, v)| (n.len(), v.len())),
                )
            } else {
                label_pairs.iter().fold(64usize, |total, (n, v)| {
                    total.saturating_add(64 + n.len() + v.len())
                })
            };
            if self
                .reserve(cost.saturating_add(id_cost).saturating_add(bounds_cost))
                .is_none()
            {
                self.demote();
                return false;
            }
        }
        self.insert(scope, series, label_pairs.iter().copied());
        reconcile |= self.slot_bounds.heap_bytes() != bounds_before;
        if self.overflowed || !self.settle(reconcile) {
            self.demote();
            return false;
        }
        true
    }

    fn demote(&mut self) {
        if let Some(charge) = &self.charge {
            charge.cache.demote();
        }
        *self = Self {
            overflowed: true,
            ..Self::default()
        };
    }

    fn insert<'l>(
        &mut self,
        scope: ScopeId,
        series: SeriesId,
        labels: impl IntoIterator<Item = (&'l [u8], &'l [u8])>,
    ) {
        let ordinal = match u32::try_from(self.series.len()) {
            Ok(ordinal) if ordinal < MANY && !self.overflowed => ordinal,
            _ => {
                self.overflowed = true;
                return;
            }
        };
        self.series.push(series);
        self.slot_bounds.record(series);
        let Self {
            scopes,
            repeated,
            nested_bytes,
            may_compact,
            hasher,
            postings,
            entries,
            overflowed,
            ..
        } = self;
        let index = scopes.entry(scope).or_default();
        let before = index.buffer_bytes();
        let mut growth = BitmapGrowth::default();
        let mut position = 0;
        for (name, value) in labels {
            let cached = index
                .last
                .get(position)
                .copied()
                .filter(|&(n, _)| &*index.names[n as usize].0 == name);
            let n = match cached
                .map(|(n, _)| n)
                .or_else(|| index.find_name(hasher, name))
            {
                Some(n) => n,
                None => {
                    let Ok(n) = u32::try_from(index.names.len()) else {
                        *overflowed = true;
                        return;
                    };
                    index
                        .names
                        .push((name.into(), LabelValues::Exact(Dictionary::default())));
                    *nested_bytes += name.len() as u64;
                    let names = &index.names;
                    index
                        .by_name
                        .insert_unique(hasher.hash_one(name), n, |&at| {
                            hasher.hash_one(&names[at as usize].0)
                        });
                    n
                }
            };
            let values = &mut index.names[n as usize].1;
            let previous = values.heap_bytes();
            let Some((v, fresh)) = values.insert(
                hasher,
                value,
                cached.map(|(_, v)| v),
                ordinal,
                repeated,
                &mut growth,
            ) else {
                *overflowed = true;
                return;
            };
            if fresh {
                *nested_bytes += values.heap_bytes() - previous;
                if !*may_compact && matches!(values, LabelValues::Exact(dict) if dict.can_compact())
                {
                    *may_compact = true;
                }
            }
            *postings += u64::from(fresh);
            *entries += 1;
            remember(&mut index.last, position, (n, v));
            position += 1;
        }
        index.last.truncate(position);
        *nested_bytes += index.buffer_bytes() - before + growth.allocated;
        // A second occurrence can double a large slot vector. Match Vec's
        // geometric growth, requesting the billed capacity explicitly.
        let extra_slots = if growth.new_slots.is_empty() {
            0
        } else {
            debug_assert_eq!(repeated.len(), repeated.capacity());
            let needed = repeated.len() + growth.new_slots.len();
            let extra = needed.next_power_of_two().max(4) - repeated.capacity();
            growth.pending_bytes = growth
                .pending_bytes
                .saturating_add(extra.saturating_mul(size_of::<RepeatedPosting>()));
            extra
        };
        if growth.pending_bytes != 0 && self.reserve_promotions(growth.pending_bytes).is_none() {
            self.overflowed = true;
            return;
        }
        if extra_slots != 0 {
            if self.repeated.try_reserve_exact(extra_slots).is_err() {
                self.overflowed = true;
                return;
            }
            for first in growth.new_slots {
                self.repeated
                    .push(RepeatedPosting::Inline([first, ordinal, MANY, MANY]));
            }
        }
        for at in growth.promotions {
            self.nested_bytes += self.repeated[at].insert(ordinal);
        }
    }

    fn posting(&self, raw: u32) -> Posting<'_> {
        if raw & MANY == 0 {
            Posting::One(raw)
        } else {
            match &self.repeated[(raw & !MANY) as usize] {
                RepeatedPosting::Inline(ids) => Posting::Few(ids),
                RepeatedPosting::Packed { base, offsets } => Posting::Packed(*base, offsets),
                RepeatedPosting::Bitmap { bits, .. } => Posting::Many(bits),
            }
        }
    }

    fn for_each_posting(
        &self,
        values: &LabelValues,
        value: &[u8],
        mut visit: impl FnMut(Posting<'_>),
    ) {
        match values {
            LabelValues::Exact(dict) => {
                if let Some(id) = dict.find(self.hasher.hash_one(value), value) {
                    visit(self.posting(dict.postings[id as usize]));
                }
            }
            LabelValues::Compact(table) => {
                let key = fingerprint(&self.hasher, value);
                for &(candidate, raw) in table.iter_hash(self.hasher.hash_one(key)) {
                    if candidate == key {
                        visit(self.posting(raw));
                    }
                }
            }
        }
    }

    fn require(&self, values: &LabelValues, selector: &ValueSelector<'_>) -> Option<RoaringBitmap> {
        let mut out = RoaringBitmap::new();
        let mut add =
            |value: &[u8]| self.for_each_posting(values, value, |posting| posting.add_to(&mut out));
        match selector {
            ValueSelector::Exact(value) => add(value),
            ValueSelector::AnyOf(candidates) => {
                for value in candidates.iter() {
                    add(value);
                }
            }
            ValueSelector::Matching(_) => return None,
        }
        Some(out)
    }

    fn count(&self, values: &LabelValues, value: &[u8]) -> u64 {
        let mut count = 0;
        self.for_each_posting(values, value, |posting| count += posting.len());
        count
    }

    // For exact filters, start with the shortest posting and check those
    // ordinals directly. Keep the bitmap planner for broad intersections,
    // predicates, disjunctions and compact dictionaries with possible collisions.
    #[inline]
    fn exact_postings<'a>(
        &'a self,
        index: &'a ScopeIndex,
        terms: &[LabelTerm<'_>],
    ) -> Option<smallvec::SmallVec<[Posting<'a>; 4]>> {
        let mut postings = smallvec::SmallVec::<[Posting<'_>; 4]>::new();
        for term in terms {
            let LabelTerm::Require {
                name,
                values: ValueSelector::Exact(value),
            } = term
            else {
                return None;
            };
            let Some(column) = index.values(&self.hasher, name) else {
                return Some(smallvec::SmallVec::new());
            };
            let LabelValues::Exact(dict) = column else {
                return None;
            };
            let Some(at) = dict.find(self.hasher.hash_one(*value), value) else {
                return Some(smallvec::SmallVec::new());
            };
            let posting = self.posting(dict.postings[at as usize]);
            postings.push(posting);
        }
        let (at, shortest) = postings.iter().enumerate().min_by_key(|(_, p)| p.len())?;
        if postings.len() > 1 && shortest.len() > MAX_PACKED as u64 {
            return None;
        }
        let first = postings.swap_remove(at);
        // Each posting is a set of ordinals drawn from this index. A
        // posting as large as the entire index cannot narrow the result.
        postings.retain(|p| p.len() != self.series.len() as u64);
        postings.push(first);
        Some(postings)
    }

    fn append_posting(
        &self,
        posting: Posting<'_>,
        filters: &[Posting<'_>],
        ids: &mut Vec<SeriesId>,
        admit: &mut impl FnMut(usize) -> bool,
    ) -> Option<()> {
        let count = posting.len() as usize;
        admit(ids.len().checked_add(count)?).then_some(())?;
        ids.reserve(count);
        posting.visit(|ordinal| {
            if filters.iter().all(|filter| filter.contains(ordinal)) {
                if let Some(id) = self.series.get(ordinal as usize) {
                    ids.push(id);
                }
            }
        });
        Some(())
    }

    fn append_candidates(
        &self,
        index: &ScopeIndex,
        clauses: &[Vec<LabelTerm<'_>>],
        ids: &mut Vec<SeriesId>,
        admit: &mut impl FnMut(usize) -> bool,
    ) -> Option<()> {
        if let [terms] = clauses {
            // No intersection or ordering work for the common single term.
            // Compact columns still need every colliding fingerprint.
            if let [LabelTerm::Require {
                name,
                values: ValueSelector::Exact(value),
            }] = terms.as_slice()
            {
                let Some(column) = index.values(&self.hasher, name) else {
                    return Some(());
                };
                let mut result = Some(());
                self.for_each_posting(column, value, |posting| {
                    if result.is_some() {
                        result = self.append_posting(posting, &[], ids, admit);
                    }
                });
                return result;
            }
            if let Some(mut postings) = self.exact_postings(index, terms) {
                let Some(first) = postings.pop() else {
                    return Some(());
                };
                return self.append_posting(first, &postings, ids, admit);
            }
        }
        let mut ordinals = RoaringBitmap::new();
        for terms in clauses {
            // Dropping an unrestricted branch would narrow the disjunction.
            ordinals |= self.clause(index, terms)?;
            admit(ids.len().checked_add(ordinals.len() as usize)?).then_some(())?;
        }
        ids.extend(
            ordinals
                .iter()
                .filter_map(|ordinal| self.series.get(ordinal as usize)),
        );
        Some(())
    }

    /// A conjunction needs at least one usable positive term. A compacted
    /// label can narrow equality lookups but cannot evaluate a predicate.
    fn clause(&self, index: &ScopeIndex, terms: &[LabelTerm<'_>]) -> Option<RoaringBitmap> {
        let mut sized = Vec::new();
        let mut predicates = Vec::new();
        for term in terms {
            if let LabelTerm::Require {
                name,
                values: selector,
            } = term
            {
                let Some(values) = index.values(&self.hasher, name) else {
                    return Some(RoaringBitmap::new());
                };
                let size = match selector {
                    ValueSelector::Exact(value) => self.count(values, value),
                    ValueSelector::AnyOf(candidates) => candidates
                        .iter()
                        .map(|value| self.count(values, value))
                        .sum(),
                    ValueSelector::Matching(predicate) => {
                        if let LabelValues::Exact(dict) = values {
                            predicates.push((dict, *predicate));
                        }
                        continue;
                    }
                };
                sized.push((size, values, selector));
            }
        }
        sized.sort_unstable_by_key(|&(size, ..)| size);
        let mut acc: Option<RoaringBitmap> = None;
        for (_, values, selector) in sized {
            let found = self.require(values, selector)?;
            let next = match acc.take() {
                None => found,
                Some(mut acc) => {
                    acc &= found;
                    acc
                }
            };
            if next.is_empty() {
                return Some(next);
            }
            acc = Some(next);
        }
        for (dict, predicate) in predicates {
            // Testing every value costs more than checking a few candidates' labels.
            let distinct = dict.postings.len() as u64;
            if acc
                .as_ref()
                .is_some_and(|acc| acc.len() < PREDICATE_FLOOR.max(distinct / 16))
            {
                continue;
            }
            let mut found = RoaringBitmap::new();
            for (id, &raw) in dict.postings.iter().enumerate() {
                if predicate.accepts(dict.value(id as u32)) {
                    self.posting(raw).add_to(&mut found);
                }
            }
            acc = Some(match acc {
                None => found,
                Some(mut acc) => {
                    acc &= found;
                    acc
                }
            });
        }
        let mut acc = acc?;
        for term in terms {
            if let LabelTerm::Exclude { name, value } = term {
                // Subtracting a collision would lose a legitimate result.
                if let Some(values @ LabelValues::Exact(_)) = index.values(&self.hasher, name) {
                    self.for_each_posting(values, value, |posting| posting.remove_from(&mut acc));
                }
            }
        }
        Some(acc)
    }

    fn stats(&self) -> LabelIndexStats {
        LabelIndexStats {
            series: self.series.len() as u64,
            postings: self.postings,
            entries: self.entries,
            heap_bytes: self.heap_bytes() as u64,
            ..LabelIndexStats::default()
        }
    }
}

impl LabelIndex {
    pub(crate) fn with_cache(cache: Option<Arc<LabelCache>>) -> Self {
        let charge = cache.clone().map(IndexCharge::empty);
        Self {
            state: RwLock::new(Generations {
                active: IndexState {
                    charge,
                    ..IndexState::default()
                },
                ..Generations::default()
            }),
            queued: Mutex::default(),
            demoted: AtomicBool::new(false),
            cache,
        }
    }

    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub(crate) fn set_generation_rows(&self, rows: usize) {
        assert!((1..=GENERATION_ROWS).contains(&rows));
        let mut state = self.state.write().unwrap();
        assert_eq!(state.stats().series, 0);
        state.rollover_rows = Some(rows);
    }

    #[cfg(test)]
    pub(crate) fn paged_image_shapes(&self) -> Vec<(usize, u8)> {
        self.state
            .read()
            .unwrap()
            .pages
            .as_ref()
            .map_or_else(Vec::new, |pages| pages.image_shapes())
    }

    /// A cold tablet should not hold a nearly full dictionary just
    /// because other tablets use little memory. Retain at least 8K rows
    /// to bound page fan-out. Never block on concurrent readers here.
    pub(crate) fn tune_generation(&self, share: usize) {
        if self.cache.is_some() {
            if let Ok(mut state) = self.state.try_write() {
                // Allow an open generation to coexist with the previous
                // sealed one. Actual allocations still use the shared cache.
                let rows = (share / (2 * 128)).clamp(8192, GENERATION_ROWS);
                state.rollover_rows = Some(1usize << rows.ilog2());
            }
        }
    }

    /// Same as [`Self::tune_generation`] plus a stable per-tablet phase that
    /// staggers generation 2 across `[base/2, base*15/16]` while leaving
    /// generation 1 full-sized and resuming full-sized generations from gen 3+.
    pub(crate) fn tune_generation_for_tablet(&self, share: usize, tablet_id: u64) {
        if self.cache.is_some() {
            if let Ok(mut state) = self.state.try_write() {
                let rows = (share / (2 * 128)).clamp(8192, GENERATION_ROWS);
                state.rollover_rows = Some(1usize << rows.ilog2());
                let phase = (tablet_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 61) as u8;
                state.stagger_phase = Some(phase);
            }
        }
    }

    /// Indexes a series. Inserting the same series again only adds a duplicate candidate.
    pub fn insert(&self, scope: ScopeId, series: SeriesId, labels: &[CanonicalLabel]) {
        if self.demoted.load(Ordering::Relaxed) {
            return;
        }
        let mut state = match self.state.try_write() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => {
                let Ok(mut queued) = self.queued.lock() else {
                    return;
                };
                // A writer may have retired the queue since try_write.
                if self.demoted.load(Ordering::Relaxed) {
                    return;
                }
                let slots = if queued.len() == queued.capacity() {
                    queued.capacity().max(4)
                } else {
                    0
                };
                let charge = self
                    .cache
                    .as_ref()
                    .and_then(|cache| IndexCharge::queued(cache, labels, slots));
                if queued.len() < MAX_QUEUED && (self.cache.is_none() || charge.is_some()) {
                    if slots != 0 {
                        queued.reserve_exact(slots);
                    }
                    queued.push(QueuedSeries {
                        charge,
                        scope,
                        series,
                        labels: labels.to_vec(),
                    });
                    return;
                }
                drop(charge);
                drop(queued);
                match self.state.write() {
                    Ok(state) => state,
                    Err(_) => return,
                }
            }
            // A panic inside the index leaves it poisoned, and lookups stop restricting.
            Err(TryLockError::Poisoned(_)) => return,
        };
        if let Ok(mut queued) = self.queued.lock() {
            for entry in std::mem::take(&mut *queued) {
                drop(entry.charge);
                if !state.insert_series(entry.scope, entry.series, &entry.labels) {
                    break;
                }
            }
        }
        self.insert_after_drain(&mut state, scope, series, labels);
    }

    /// Zero-allocation insert path for cold recovery rebuilds. Returns `true`
    /// if at least one sealed generation is ready for paging.
    pub(crate) fn insert_pairs_and_report_sealed(
        &self,
        scope: ScopeId,
        series: SeriesId,
        label_pairs: &[(&[u8], &[u8])],
    ) -> bool {
        if self.demoted.load(Ordering::Relaxed) {
            return false;
        }
        let Ok(mut state) = self.state.write() else {
            return false;
        };
        if let Ok(mut queued) = self.queued.lock() {
            for entry in std::mem::take(&mut *queued) {
                drop(entry.charge);
                if !state.insert_series(entry.scope, entry.series, &entry.labels) {
                    break;
                }
            }
        }
        if !state.insert_series_pairs(scope, series, label_pairs) {
            self.demoted.store(true, Ordering::Relaxed);
            let mut queued = self.queued.lock().unwrap_or_else(|err| err.into_inner());
            let discarded = std::mem::take(&mut *queued);
            drop(queued);
            drop(discarded);
            return false;
        }
        !state.sealed.is_empty()
    }

    fn insert_after_drain(
        &self,
        state: &mut Generations,
        scope: ScopeId,
        series: SeriesId,
        labels: &[CanonicalLabel],
    ) {
        if state.insert_series(scope, series, labels) {
            return;
        }
        // Also covers a failed queued insert. Keep the state -> queue lock
        // order. The mutex orders the relaxed recheck against this store:
        // an earlier enqueue is drained here, a later one sees retirement.
        self.demoted.store(true, Ordering::Relaxed);
        let mut queued = self.queued.lock().unwrap_or_else(|err| err.into_inner());
        let discarded = std::mem::take(&mut *queued);
        drop(queued);
        drop(discarded);
    }

    /// Count all resident postings, including compact fingerprint collisions,
    /// before expanding them. Each page checks the remaining room before
    /// translation. An oversized result must not trigger a directory scan.
    #[cfg(test)]
    pub(crate) fn bounded_metric_candidates(
        &self,
        scope: ScopeId,
        metric: &[u8],
        max_ids: usize,
        on_demoted: impl FnOnce() -> Option<Vec<SeriesId>>,
    ) -> Option<Vec<SeriesId>> {
        self.bounded_metric_candidates_for_bounds(scope, metric, max_ids, None, on_demoted)
    }

    pub(crate) fn bounded_metric_candidates_for_bounds(
        &self,
        scope: ScopeId,
        metric: &[u8],
        max_ids: usize,
        bounds: Option<&crate::parts::SlotLocalBounds>,
        on_demoted: impl FnOnce() -> Option<Vec<SeriesId>>,
    ) -> Option<Vec<SeriesId>> {
        let state = self.state.read().ok()?;
        if state.active.overflowed {
            drop(state);
            return on_demoted();
        }
        let values = state.iter().filter_map(|generation| {
            if bounds.is_some_and(|b| !generation.slot_bounds.overlaps(b)) {
                return None;
            }
            let index = generation.scopes.get(&scope)?;
            Some((generation, index.values(&generation.hasher, b"__name__")?))
        });
        let pages = state.pages.clone();
        let mut ids = if let Some(bounds) = bounds {
            let mut ids = Vec::new();
            let queued = self.queued.lock().ok()?;
            for entry in queued.iter().filter(|entry| entry.scope == scope) {
                if bounds.may_contain(entry.series) {
                    if ids.len() >= max_ids {
                        return None;
                    }
                    ids.push(entry.series);
                }
            }
            drop(queued);
            let mut ok = true;
            for (generation, column) in values {
                let mut add = |ordinal: u32| {
                    if !ok {
                        return;
                    }
                    if let Some(id) = generation.series.get(ordinal as usize) {
                        if bounds.may_contain(id) {
                            if ids.len() >= max_ids {
                                ok = false;
                                return;
                            }
                            ids.push(id);
                        }
                    }
                };
                generation.for_each_posting(column, metric, |posting| posting.visit(&mut add));
                if !ok {
                    return None;
                }
            }
            drop(state);
            ids
        } else {
            let room = values
                .clone()
                .try_fold(max_ids, |room, (generation, column)| {
                    room.checked_sub(usize::try_from(generation.count(column, metric)).ok()?)
                })?;

            // Keep the state lock through the queue snapshot, as in candidates().
            // Charge duplicates too, before sorting and deduplicating in place.
            let queued = self.queued.lock().ok()?;
            let pending = queued.iter().filter(|entry| entry.scope == scope);
            let pending_count = pending.clone().take(room.saturating_add(1)).count();
            if pending_count > room {
                return None;
            }
            let total = max_ids - room + pending_count;
            let mut ids = Vec::with_capacity(total);
            if pending_count != 0 {
                ids.extend(pending.map(|entry| entry.series));
            }
            drop(queued);
            for (generation, column) in values {
                let mut add = |ordinal: u32| {
                    if let Some(id) = generation.series.get(ordinal as usize) {
                        ids.push(id);
                    }
                };
                generation.for_each_posting(column, metric, |posting| posting.visit(&mut add));
            }
            drop(state);
            if ids.len() != total {
                return None;
            }
            ids
        };
        if let Some(pages) = pages {
            pages.append_metric(scope, metric, max_ids, bounds, &mut ids)?;
        }
        ids.sort_unstable();
        ids.dedup();
        if bounds.is_some() && ids.capacity() > max_ids {
            ids.shrink_to(max_ids);
        }
        Some(ids)
    }

    /// Returns the ascending, deduplicated candidates in `scope` for the disjunction of
    /// `clauses`, or `None` when any clause cannot be safely restricted.
    pub fn candidates(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
    ) -> Option<Vec<SeriesId>> {
        self.candidates_if(scope, clauses, |_| true)
    }

    /// Check the cumulative expansion before allocating or translating the
    /// next posting. Rejecting any generation or the queue discards the prefix.
    pub(crate) fn candidates_if(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        admit: impl FnMut(usize) -> bool,
    ) -> Option<Vec<SeriesId>> {
        self.candidates_if_bounds(scope, clauses, None, admit)
    }

    pub(crate) fn candidates_if_bounds(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        bounds: Option<&crate::parts::SlotLocalBounds>,
        mut admit: impl FnMut(usize) -> bool,
    ) -> Option<Vec<SeriesId>> {
        if clauses
            .iter()
            .any(|terms| !terms.iter().any(LabelTerm::restricts))
        {
            return None;
        }
        let state = self
            .state
            .read()
            .ok()
            .filter(|state| !state.active.overflowed)?;
        let mut out = Vec::new();
        let pages = state.pages.clone();
        for generation in state.iter() {
            if bounds.is_some_and(|b| !generation.slot_bounds.overlaps(b)) {
                continue;
            }
            if let Some(index) = generation.scopes.get(&scope) {
                let before = out.len();
                generation.append_candidates(index, clauses, &mut out, &mut admit)?;
                if let Some(b) = bounds {
                    let mut write = before;
                    for read in before..out.len() {
                        let id = out[read];
                        if b.may_contain(id) {
                            out[write] = id;
                            write += 1;
                        }
                    }
                    out.truncate(write);
                }
            }
        }
        // Hold the read lock so no insert can fold the queue between the two reads.
        let queued = self.queued.lock().ok()?;
        for entry in queued.iter().filter(|entry| entry.scope == scope) {
            if bounds.is_none_or(|b| b.may_contain(entry.series)) {
                admit(out.len().checked_add(1)?).then_some(())?;
                out.push(entry.series);
            }
        }
        drop(queued);
        drop(state);
        // Never fault in a scratch page while holding the insert lock.
        if let Some(pages) = pages {
            pages.append_candidates(scope, clauses, bounds, &mut out, &mut admit)?;
        }
        out.sort_unstable();
        out.dedup();
        Some(out)
    }

    pub fn stats(&self) -> LabelIndexStats {
        let mut stats = self.state.read().map(|s| s.stats()).unwrap_or_default();
        if let Ok(queued) = self.queued.lock() {
            stats.series += queued.len() as u64;
        }
        stats
    }

    /// Returns true if this index has been permanently demoted to full scan.
    pub fn is_demoted(&self) -> bool {
        self.demoted.load(Ordering::Relaxed)
    }
}

fn pairs(labels: &[CanonicalLabel]) -> impl Iterator<Item = (&[u8], &[u8])> {
    labels
        .iter()
        .map(|label| (label.name.as_bytes(), label.value.as_bytes()))
}

fn remember(last: &mut Vec<(u32, u32)>, position: usize, entry: (u32, u32)) {
    match last.get_mut(position) {
        Some(slot) => *slot = entry,
        None => last.push(entry),
    }
}

impl fmt::Debug for LabelIndex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let series = self.state.read().map_or(0, |s| s.stats().series);
        f.debug_struct("LabelIndex")
            .field("series", &series)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::SlotId;
    use proptest::prelude::*;

    fn id(slot: u16, local: u64) -> SeriesId {
        SeriesId::encode(SlotId(slot), local).expect("series id")
    }

    fn labels(pairs: &[(&str, &str)]) -> Vec<CanonicalLabel> {
        pairs
            .iter()
            .map(|(name, value)| CanonicalLabel::new(*name, *value).expect("label"))
            .collect()
    }

    struct Prefix(&'static [u8]);

    impl ValuePredicate for Prefix {
        fn accepts(&self, value: &[u8]) -> bool {
            value.starts_with(self.0)
        }
    }

    fn exact<'a>(name: &'a str, value: &'a str) -> LabelTerm<'a> {
        LabelTerm::Require {
            name: name.as_bytes(),
            values: ValueSelector::Exact(value.as_bytes()),
        }
    }

    // Independent allocation census, including unused directory and tail capacity.
    fn series_allocations(series: &SeriesIds) -> usize {
        let payload = series
            .full
            .iter()
            .chain([&series.tail])
            .map(|block| match block {
                IdBlock::Narrow(ids) => ids.capacity() * size_of::<u32>(),
                IdBlock::Wide(ids) => ids.capacity() * size_of::<SeriesId>(),
            });
        series.full.capacity() * size_of::<IdBlock>() + payload.sum::<usize>()
    }

    #[test]
    fn ordinal_blocks_widen_locally_and_preserve_raw_ids_and_order() {
        let max = id(4095, (1 << 20) - 1);
        let wide = id(0, 1 << 20);
        assert_eq!(narrow_id(max), Some(u32::MAX));
        assert_eq!(narrow_id(wide), None);
        for at in [0, 1, 4, IDS_PER_BLOCK / 2, IDS_PER_BLOCK - 1] {
            let mut ids = SeriesIds::default();
            let mut expected = Vec::new();
            for n in 0..3 * IDS_PER_BLOCK {
                let next = if n == IDS_PER_BLOCK + at {
                    wide
                } else if n % 3 == 0 {
                    max
                } else {
                    id((n % 4096) as u16, n as u64 + 1)
                };
                let before = ids.heap_bytes();
                let (cost, _) = ids.append_cost(next);
                ids.push(next);
                expected.push(next);
                assert!(ids.heap_bytes() <= before + cost);
            }
            assert!(matches!(ids.full[0], IdBlock::Narrow(_)));
            assert!(matches!(ids.full[1], IdBlock::Wide(_)));
            assert!(matches!(ids.tail, IdBlock::Narrow(_)));
            for extra in [
                SeriesId(4096 << 48),
                SeriesId(u64::MAX),
                id(4095, SeriesId::MAX_LOCAL_ID),
            ] {
                ids.push(extra);
                expected.push(extra);
            }
            assert_eq!(ids.len(), expected.len());
            assert_eq!(ids.heap_bytes(), series_allocations(&ids));
            for (n, id) in expected.into_iter().enumerate() {
                assert_eq!(ids.get(n), Some(id));
            }
            assert_eq!(ids.get(ids.len()), None);
        }
    }

    #[test]
    fn ordinal_blocks_reduce_allocated_capacity_against_flat_ids() {
        let mut ids = SeriesIds::default();
        let mut wide = SeriesIds::default();
        let mut flat = Vec::with_capacity(64 * IDS_PER_BLOCK);
        for n in 0..64 * IDS_PER_BLOCK {
            let next = id((n % 4096) as u16, (n / 4096 + 1) as u64);
            flat.push(next);
            ids.push(next);
            // The last append upgrades every block in this worst case.
            wide.push(if (n + 1) % IDS_PER_BLOCK == 0 {
                id(4095, SeriesId::MAX_LOCAL_ID)
            } else {
                next
            });
        }
        let old = flat.capacity() * size_of::<SeriesId>();
        let new = series_allocations(&ids);
        let worst = series_allocations(&wide);
        assert_eq!(ids.heap_bytes(), new);
        assert_eq!(wide.heap_bytes(), worst);
        assert!(new * 100 <= old * 52, "flat={old} blocked={new}");
        assert!(worst * 100 <= old * 102, "flat={old} wide={worst}");
        eprintln!(
            "rows={} flat_bytes={old} narrow_bytes={new} wide_bytes={worst}",
            flat.len()
        );
    }

    #[test]
    fn small_cache_and_queued_wide_ids_keep_exact_candidates() {
        let scope = ScopeId(1);
        let row = labels(&[("job", "m")]);
        let terms = [vec![exact("job", "m")]];
        let cache = Arc::new(LabelCache::new(2048));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        let first = id(4095, (1 << 20) - 1);
        let wide = id(1, SeriesId::MAX_LOCAL_ID);
        index.insert(scope, first, &row);
        {
            let state = &index.state.read().unwrap().active;
            assert_eq!(series_allocations(&state.series), 4 * size_of::<u32>());
            assert_eq!(cache.measured_bytes(), state.heap_bytes());
            assert_eq!(cache.stats().eager_bytes, state.heap_bytes());
        }
        assert_eq!(index.candidates(scope, &terms), Some(vec![first]));
        drop(index);
        assert_eq!(cache.measured_bytes(), 0);

        let cache = Arc::new(LabelCache::new(64 << 10));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        index.insert(scope, first, &row);
        let held = index.state.read().unwrap();
        index.insert(scope, wide, &row);
        index.insert(ScopeId(2), id(0, 1), &row);
        drop(held);
        assert_eq!(index.candidates(scope, &terms), Some(vec![wide, first]));
        index.insert(scope, first, &row);
        assert_eq!(index.candidates(scope, &terms), Some(vec![wide, first]));
        assert_eq!(index.candidates(ScopeId(2), &terms), Some(vec![id(0, 1)]));
        assert_eq!(index.stats().series, 4);
        assert_eq!(cache.measured_bytes(), index.stats().heap_bytes as usize);
        drop(index);
        assert_eq!(cache.stats().eager_bytes, 0);
    }

    #[test]
    fn widening_reserves_the_whole_replacement_then_releases_the_narrow_charge() {
        let scope = ScopeId(1);
        let row = labels(&[("job", "m")]);
        let wide = id(4095, 1 << 20);
        let budget = 64 << 10;
        let replacement = IDS_PER_BLOCK * size_of::<SeriesId>();
        for fits in [false, true] {
            let cache = Arc::new(LabelCache::new(budget));
            let index = LabelIndex::with_cache(Some(cache.clone()));
            for n in 1..IDS_PER_BLOCK {
                index.insert(scope, id(1, n as u64), &row);
            }
            let (before, bounds_before, bounds_growth) = {
                let mut guard = index.state.write().unwrap();
                let state = &mut guard.active;
                assert!(state.settle(true));
                assert_eq!(state.series.append_cost(wide).0, replacement);
                (
                    state.heap_bytes(),
                    state.slot_bounds.heap_bytes(),
                    state.slot_bounds.next_growth_bytes(wide),
                )
            };
            // The smaller allowance covers the net increase but cannot hold
            // both buffers. The larger includes the existing label estimate.
            let room = if fits {
                replacement + bounds_growth + 64 + 64 + 3 + 1
            } else {
                replacement - 1
            };
            let other = budget * 3 / 4 - before - room;
            assert!(cache.resize(0, other));
            index.insert(scope, wide, &row);
            assert!(cache.resize(other, 0));
            let found = index.candidates(scope, &[vec![exact("job", "m")]]);
            if fits {
                let bounds_after = index.state.read().unwrap().active.slot_bounds.heap_bytes();
                let expected = before + replacement - IDS_PER_BLOCK * size_of::<u32>()
                    + bounds_after
                    - bounds_before;
                assert_eq!(cache.measured_bytes(), expected);
                assert_eq!(cache.stats().eager_bytes, expected);
                assert_eq!(cache.stats().demotions, 0);
                let found = found.unwrap();
                assert_eq!(found.len(), IDS_PER_BLOCK);
                assert_eq!(found.last(), Some(&wide));
            } else {
                assert!(found.is_none());
                assert_eq!(cache.stats().demotions, 1);
            }
            drop(index);
            assert_eq!(cache.measured_bytes(), 0);
            assert_eq!(cache.stats().eager_bytes, 0);
        }
    }

    #[test]
    fn require_exclude_and_scopes() {
        let index = LabelIndex::new();
        let (a, b, c, d) = (id(3, 1), id(1, 7), id(2, 2), id(1, 9));
        index.insert(
            ScopeId(1),
            a,
            &labels(&[("__name__", "up"), ("job", "api")]),
        );
        index.insert(ScopeId(1), b, &labels(&[("__name__", "up"), ("job", "db")]));
        index.insert(
            ScopeId(1),
            c,
            &labels(&[("__name__", "cpu"), ("job", "api")]),
        );
        index.insert(
            ScopeId(2),
            d,
            &labels(&[("__name__", "up"), ("job", "api")]),
        );
        let find = |clauses: &[Vec<LabelTerm<'_>>]| index.candidates(ScopeId(1), clauses);
        assert_eq!(find(&[vec![exact("__name__", "up")]]), Some(vec![b, a]));
        assert_eq!(
            find(&[vec![
                exact("__name__", "up"),
                LabelTerm::Exclude {
                    name: b"job",
                    value: b"db"
                }
            ]]),
            Some(vec![a])
        );
        let any = [b"cpu".to_vec(), b"nope".to_vec()];
        assert_eq!(
            find(&[vec![LabelTerm::Require {
                name: b"__name__",
                values: ValueSelector::AnyOf(&any)
            }]]),
            Some(vec![c])
        );
        let prefix = Prefix(b"d");
        assert_eq!(
            find(&[
                vec![LabelTerm::Require {
                    name: b"job",
                    values: ValueSelector::Matching(&prefix)
                }],
                vec![exact("__name__", "up")]
            ]),
            Some(vec![b, a])
        );
        assert_eq!(
            find(&[vec![exact("job", "api"), exact("job", "db")]]),
            Some(vec![])
        );
        assert_eq!(
            find(&[vec![LabelTerm::Exclude {
                name: b"job",
                value: b"db"
            }]]),
            None
        );
        assert_eq!(find(&[]), Some(Vec::new()));
        assert_eq!(
            index.candidates(ScopeId(9), &[vec![exact("__name__", "up")]]),
            Some(vec![])
        );
        assert_eq!(
            index.candidates(ScopeId(2), &[vec![exact("__name__", "up")]]),
            Some(vec![d])
        );
        let stats = index.stats();
        assert_eq!((stats.series, stats.postings, stats.entries), (4, 6, 8));
    }

    #[test]
    fn inserts_during_a_lookup_are_queued_and_still_found() {
        for cache in [None, Some(Arc::new(LabelCache::new(8192)))] {
            exercise_queued_insert(LabelIndex::with_cache(cache.clone()));
            if let Some(cache) = cache {
                assert_eq!(cache.stats().eager_bytes, 0);
            }
        }
    }

    fn exercise_queued_insert(index: LabelIndex) {
        let first = id(1, 1);
        index.insert(ScopeId(1), first, &labels(&[("__name__", "up")]));
        let held = index.state.read().expect("read lock");
        let queued = id(1, 2);
        index.insert(ScopeId(1), queued, &labels(&[("__name__", "other")]));
        assert_eq!(index.queued.lock().expect("queue").len(), 1);
        drop(held);
        let up = || vec![vec![exact("__name__", "up")]];
        // Queued series are candidates of every lookup in their scope.
        assert_eq!(
            index.candidates(ScopeId(1), &up()),
            Some(vec![first, queued])
        );
        let bounded = |scope, max| {
            index.bounded_metric_candidates(scope, b"up", max, || panic!("eager index"))
        };
        assert_eq!(bounded(ScopeId(1), 1), None);
        let ids = bounded(ScopeId(1), 2).unwrap();
        assert_eq!(ids, [first, queued]);
        assert!(ids.capacity() <= 2);
        assert_eq!(bounded(ScopeId(2), 0), Some(vec![]));
        index.insert(ScopeId(1), id(1, 3), &labels(&[("__name__", "up")]));
        assert!(index.queued.lock().expect("queue").is_empty());
        assert_eq!(bounded(ScopeId(1), 2), Some(vec![first, id(1, 3)]));
        assert_eq!(
            index.candidates(ScopeId(1), &up()),
            Some(vec![first, id(1, 3)])
        );
    }

    #[test]
    fn bounded_metric_accepts_the_last_bitmap_id_but_never_a_prefix() {
        let index = LabelIndex::new();
        let scope = ScopeId(3);
        let metric = labels(&[("__name__", "up")]);
        let read = || index.bounded_metric_candidates(scope, b"up", 8192, || panic!("eager index"));
        for n in (1..=8192).rev() {
            index.insert(scope, id(1, n), &metric);
        }
        let full = read().unwrap();
        assert_eq!(full.capacity(), 8192);
        assert!(full.into_iter().eq((1..=8192).map(|n| id(1, n))));
        index.insert(scope, id(1, 8193), &metric);
        assert_eq!(read(), None);
    }

    #[test]
    fn bounded_metric_counts_all_compact_collisions_before_expanding_a_bitmap() {
        let index = Arc::new(LabelIndex::with_cache(Some(Arc::new(LabelCache::new(
            1 << 20,
        )))));
        index.set_generation_rows(6);
        let scope = ScopeId(1);
        for n in 1..=6 {
            let metric = if n == 1 { "other" } else { "up" };
            index.insert(scope, id(1, n), &labels(&[("__name__", metric)]));
        }
        let read =
            |max| index.bounded_metric_candidates(scope, b"up", max, || panic!("eager index"));
        assert_eq!(read(4), None);
        let ids = read(5).unwrap();
        assert_eq!(ids, (2..=6).map(|n| id(1, n)).collect::<Vec<_>>());
        assert!(ids.capacity() <= 5);
        {
            // Force both original postings to have the same fingerprint.
            let mut guard = index.state.write().unwrap();
            let state = &mut guard.active;
            let IndexState { scopes, hasher, .. } = state;
            let values = &mut scopes.get_mut(&scope).unwrap().names[0].1;
            let LabelValues::Exact(dict) = values else {
                panic!("exact dictionary")
            };
            let key = fingerprint(hasher, b"up");
            let mut table = HashTable::new();
            for &raw in &dict.postings {
                table.insert_unique(hasher.hash_one(key), (key, raw), |row| {
                    hasher.hash_one(row.0)
                });
            }
            *values = LabelValues::Compact(table);
        }
        assert_eq!(read(5), None);
        assert_eq!(read(6), Some((1..=6).map(|n| id(1, n)).collect::<Vec<_>>()));
        index.insert(scope, id(1, 7), &labels(&[("__name__", "new")]));
        assert!(index.page_plan().unwrap().publish(page_writer()).unwrap());
        assert_eq!(read(5), None);
        assert_eq!(read(6), Some((1..=6).map(|n| id(1, n)).collect::<Vec<_>>()));
        assert_eq!(
            index.candidates(scope, &[vec![exact("__name__", "up")]]),
            read(6)
        );
    }

    fn page_writer() -> hourwing_faultfs::PageWriter {
        use hourwing_faultfs::{Fs, RealFs};
        RealFs::default()
            .page_writer(&std::env::temp_dir())
            .unwrap()
            .unwrap()
    }

    #[test]
    fn smaller_tablet_share_rolls_over_on_the_next_insert_without_renumbering() {
        let index = Arc::new(LabelIndex::with_cache(Some(Arc::new(LabelCache::new(
            8 << 20,
        )))));
        let scope = ScopeId(1);
        let row = labels(&[("__name__", "requests")]);
        for i in 1..=8200 {
            index.insert(scope, id(1, i), &row);
        }
        {
            let reader = index.state.read().unwrap();
            index.tune_generation(1);
            assert_eq!(reader.rollover_rows, None);
        }
        index.tune_generation(1);
        assert!(index.page_plan().is_none());
        index.insert(scope, id(1, 8201), &row);
        assert!(index.page_plan().unwrap().publish(page_writer()).unwrap());
        index.tune_generation(usize::MAX);
        assert_eq!(
            index.state.read().unwrap().rollover_rows,
            Some(GENERATION_ROWS)
        );
        let got = index
            .bounded_metric_candidates(scope, b"requests", 8201, || panic!("demoted"))
            .unwrap();
        assert_eq!(got, (1..=8201).map(|i| id(1, i)).collect::<Vec<_>>());
    }

    #[test]
    fn page_publication_preserves_queued_rows_scopes_and_reader_charges() {
        let cache = Arc::new(LabelCache::new(4 << 20));
        let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
        index.set_generation_rows(2);
        let scope = ScopeId(1);
        let other = ScopeId(2);
        let a = id(4, 1);
        let b = id(2, SeriesId::MAX_LOCAL_ID);
        let c = id(0, 5);
        let row = |v| labels(&[("__name__", "requests"), ("pod", v)]);
        let all = [vec![exact("__name__", "requests")]];
        let metric =
            |max| index.bounded_metric_candidates(scope, b"requests", max, || panic!("demoted"));
        index.insert(scope, a, &row("a"));
        index.insert(other, id(1, 42), &row("a"));
        index.insert(scope, b, &row("b"));
        let slow = index.page_plan().unwrap();
        let first = index.page_plan().unwrap();
        let pin = index.state.read().unwrap();
        index.insert(scope, a, &row("a"));
        index.insert(scope, c, &row("c"));
        assert_eq!(pin.sealed[0].series.get(0), Some(a));
        drop(pin);
        assert!(first.publish(page_writer()).unwrap());
        assert_eq!(index.stats().paged_series, 2);
        assert_eq!(metric(3), None);
        assert_eq!(metric(4), Some(vec![c, b, a]));
        index.insert(other, id(1, 43), &row("b"));
        let reader = index.state.read().unwrap().pages.clone().unwrap();
        assert!(index.page_plan().unwrap().publish(page_writer()).unwrap());
        assert!(!slow.publish(page_writer()).unwrap());
        assert!(index.page_plan().is_none());
        assert_eq!(index.stats().paged_series, 4);
        let mut pinned_ids = Vec::new();
        reader
            .append_candidates(scope, &all, None, &mut pinned_ids, &mut |_| true)
            .unwrap();
        assert_eq!(pinned_ids, [a]);
        assert!(cache.measured_bytes() > index.stats().heap_bytes as usize);
        drop(reader);
        assert_eq!(cache.measured_bytes(), index.stats().heap_bytes as usize);
        assert_eq!(metric(3), None);
        assert_eq!(metric(4), Some(vec![c, b, a]));
        assert!(metric(4).unwrap().capacity() <= 4);
        assert_eq!(index.candidates_if(scope, &all, |n| n <= 3), None);
        assert_eq!(
            index.candidates_if(scope, &all, |n| n <= 4),
            Some(vec![c, b, a])
        );
        assert_eq!(
            index.candidates(scope, &[vec![exact("pod", "a")]]),
            Some(vec![a])
        );
        assert_eq!(
            index.candidates(other, &[vec![exact("pod", "a")]]),
            Some(vec![id(1, 42)])
        );
        let alternatives = [vec![exact("pod", "b")], vec![exact("pod", "c")]];
        assert_eq!(index.candidates(scope, &alternatives), Some(vec![c, b]));
        let predicate = LabelTerm::Require {
            name: b"pod",
            values: ValueSelector::Matching(&Prefix(b"a")),
        };
        assert_eq!(
            index.candidates(scope, &[vec![exact("pod", "b")], vec![predicate]]),
            None
        );
        for _ in 0..2 {
            let mut image = index.page_to_trim().unwrap();
            image.unpin();
        }
        assert_eq!(index.candidates(scope, &all), Some(vec![c, b, a]));
        drop(index);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }

    fn assert_failed_page_build_stats(
        before: LabelIndexStats,
        after: LabelIndexStats,
        max_elapsed_ms: u64,
    ) {
        assert!(after.max_sealed_wait_ms >= before.max_sealed_wait_ms);
        assert!(after.max_sealed_wait_ms <= max_elapsed_ms);
        assert_eq!(
            after,
            LabelIndexStats {
                max_sealed_wait_ms: after.max_sealed_wait_ms,
                ..before
            }
        );
    }

    #[test]
    fn failed_page_build_keeps_the_complete_source_and_releases_reservations() {
        let budget = 1 << 20;
        let cache = Arc::new(LabelCache::new(budget));
        let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
        index.set_generation_rows(1);
        for n in 1..=3 {
            index.insert(ScopeId(1), id(1, n), &labels(&[("job", "a")]));
        }
        let sealed_before: Vec<(Arc<IndexState>, std::time::Instant)> = index
            .state
            .read()
            .unwrap()
            .sealed
            .iter()
            .map(|generation| {
                (
                    Arc::clone(generation),
                    generation.sealed_at.expect("sealed generation timestamp"),
                )
            })
            .collect();
        assert_eq!(sealed_before.len(), 2);
        let oldest_sealed_at = sealed_before.iter().map(|(_, at)| *at).min().unwrap();
        let before = index.stats();
        let held = budget * 3 / 4 - cache.stats().eager_bytes - 4096;
        assert!(cache.resize(0, held));
        let charged = cache.stats().eager_bytes;
        assert!(index.page_plan().unwrap().publish(page_writer()).is_err());
        assert_eq!(cache.stats().eager_bytes, charged);
        assert!(cache.resize(held, 0));
        let mut invalid = page_writer();
        invalid.append(b"occupied").unwrap();
        assert!(index.page_plan().unwrap().publish(invalid).is_err());
        let after = index.stats();
        let max_elapsed_ms =
            u64::try_from(oldest_sealed_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        {
            let state = index.state.read().unwrap();
            assert_eq!(state.sealed.len(), sealed_before.len());
            for (current, (expected, expected_at)) in state.sealed.iter().zip(&sealed_before) {
                assert!(Arc::ptr_eq(current, expected));
                assert_eq!(current.sealed_at, Some(*expected_at));
            }
        }
        drop(sealed_before);
        assert_failed_page_build_stats(before, after, max_elapsed_ms);
        let query = || index.candidates(ScopeId(1), &[vec![exact("job", "a")]]);
        assert_eq!(query(), Some(vec![id(1, 1), id(1, 2), id(1, 3)]));
        assert!(index.page_plan().unwrap().publish(page_writer()).unwrap());
        assert_eq!(query(), Some(vec![id(1, 1), id(1, 2), id(1, 3)]));
        let stale = index.page_plan().unwrap();
        let held = budget * 3 / 4 - cache.stats().eager_bytes;
        assert!(cache.resize(0, held));
        index.insert(ScopeId(1), id(1, 4), &labels(&[("job", "b")]));
        assert!(cache.resize(held, 0));
        assert!(!stale.publish(page_writer()).unwrap());
        assert_eq!(index.stats(), LabelIndexStats::default());
        assert_eq!(query(), None);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }

    #[test]
    fn failed_page_build_preserves_aged_sealed_wait_without_reset() {
        let budget = 1 << 20;
        let cache = Arc::new(LabelCache::new(budget));
        let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
        index.set_generation_rows(1);
        for n in 1..=3 {
            index.insert(ScopeId(1), id(1, n), &labels(&[("job", "a")]));
        }
        let aged_ms = 50u64;
        let aged = {
            let mut state = index.state.write().unwrap();
            let first = Arc::get_mut(&mut state.sealed[0]).expect("exclusive sealed source");
            let orig = first.sealed_at.expect("sealed generation timestamp");
            let aged = orig
                .checked_sub(std::time::Duration::from_millis(aged_ms))
                .expect("monotonic clock uptime exceeds 50ms");
            first.sealed_at = Some(aged);
            aged
        };
        let sealed_before: Vec<(Arc<IndexState>, std::time::Instant)> = index
            .state
            .read()
            .unwrap()
            .sealed
            .iter()
            .map(|generation| {
                (
                    Arc::clone(generation),
                    generation.sealed_at.expect("sealed generation timestamp"),
                )
            })
            .collect();
        assert_eq!(sealed_before.len(), 2);
        let before = index.stats();
        assert!(before.max_sealed_wait_ms >= aged_ms);

        let held = budget * 3 / 4 - cache.stats().eager_bytes - 4096;
        assert!(cache.resize(0, held));
        let charged = cache.stats().eager_bytes;
        assert!(index.page_plan().unwrap().publish(page_writer()).is_err());
        assert_eq!(cache.stats().eager_bytes, charged);
        assert!(cache.resize(held, 0));

        let mut invalid = page_writer();
        invalid.append(b"occupied").unwrap();
        assert!(index.page_plan().unwrap().publish(invalid).is_err());

        let after = index.stats();
        let max_elapsed_ms = u64::try_from(aged.elapsed().as_millis()).unwrap_or(u64::MAX);
        {
            let state = index.state.read().unwrap();
            assert_eq!(state.sealed.len(), sealed_before.len());
            for (current, (expected, expected_at)) in state.sealed.iter().zip(&sealed_before) {
                assert!(Arc::ptr_eq(current, expected));
                assert_eq!(current.sealed_at, Some(*expected_at));
            }
        }
        drop(sealed_before);
        assert!(after.max_sealed_wait_ms >= aged_ms);
        assert_failed_page_build_stats(before, after, max_elapsed_ms);
        assert_failed_page_build_stats(
            before,
            LabelIndexStats {
                max_sealed_wait_ms: before.max_sealed_wait_ms + 1,
                ..before
            },
            before.max_sealed_wait_ms + 1,
        );
        drop(index);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }

    #[test]
    fn one_row_scopes_cannot_leave_unbilled_buffers_between_checks() {
        let budget = 96 << 10;
        let cache = Arc::new(LabelCache::new(budget));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        let row = labels(&[("__name__", "m")]);
        for n in 1..=512 {
            let before = cache.measured_bytes();
            let next = id(1, u64::from(n));
            let allowance = {
                let state = &index.state.read().unwrap().active;
                state.first_row_cost(&row)
                    + state.series.append_cost(next).0
                    + state.slot_bounds.next_growth_bytes(next)
            };
            index.insert(ScopeId(n), next, &row);
            let state = &index.state.read().unwrap().active;
            if n <= 32 {
                assert_eq!(state.scopes.len(), n as usize);
            }
            // Independent census of the allocations in this singleton workload.
            assert!(state.repeated.is_empty());
            let mut bytes = series_allocations(&state.series)
                + state.slot_bounds.heap_bytes()
                + state.scopes.allocation_size();
            for scope in state.scopes.values() {
                bytes += scope.buffer_bytes() as usize;
                for (name, values) in &scope.names {
                    bytes += name.len() + values.heap_bytes() as usize;
                }
            }
            assert_eq!(state.heap_bytes(), bytes);
            assert_eq!(cache.measured_bytes(), bytes);
            assert!(bytes <= before + allowance);
            assert_eq!(bytes, cache.stats().eager_bytes);
            assert!(cache.stats().eager_bytes <= budget * 3 / 4);
        }
        assert_eq!(cache.stats().demotions, 1);
        assert_eq!(cache.stats().eager_bytes, 0);
        for scope in [ScopeId(1), ScopeId(512)] {
            assert!(index
                .candidates(scope, &[vec![exact("__name__", "m")]])
                .is_none());
        }
    }

    #[test]
    fn capacity_jump_demotes_only_the_growing_tablet() {
        let budget = 8192;
        let cache = Arc::new(LabelCache::new(budget));
        let scope = ScopeId(7);
        let row = labels(&[("job", "m")]);
        let pinned = LabelIndex::with_cache(Some(cache.clone()));
        pinned.insert(scope, id(2, 1), &row);
        let retained = cache.measured_bytes();
        let index = LabelIndex::with_cache(Some(cache.clone()));
        for n in 1..=MAX_PACKED as u64 {
            index.insert(scope, id(1, n), &row);
        }
        assert!(index.state.write().unwrap().active.settle(true));
        // Leave room for the payload and ID growth, but not the first bitmap.
        let next = id(1, MAX_PACKED as u64 + 1);
        let id_cost = index
            .state
            .read()
            .unwrap()
            .active
            .series
            .append_cost(next)
            .0;
        let other = budget * 3 / 4 - cache.stats().eager_bytes - id_cost - 160;
        assert!(cache.resize(0, other));
        index.insert(scope, next, &row);
        assert_eq!(cache.stats().demotions, 1);
        assert!(cache.resize(other, 0));
        assert_eq!(cache.measured_bytes(), retained);
        assert_eq!(cache.stats().eager_bytes, retained);
        let terms = [vec![exact("job", "m")]];
        assert!(index.candidates(scope, &terms).is_none());
        assert_eq!(pinned.candidates(scope, &terms), Some(vec![id(2, 1)]));
        drop(pinned);
        assert_eq!(cache.measured_bytes(), 0);
        assert_eq!(cache.stats().eager_bytes, 0);
    }

    #[test]
    fn multi_label_promotions_reserve_the_whole_row_before_allocating() {
        let budget = 1 << 20;
        let scope = ScopeId(1);
        let row: Vec<_> = (0..512)
            .map(|n| CanonicalLabel::new(format!("k{n:03}"), "v").unwrap())
            .collect();
        // First allocation, offset vector growth, then conversion. At the
        // last boundary all old offset buffers are still charged at admission.
        for (count, bytes) in [(4, 16), (8, 16), (128, 4 * 40 + 256 * 2)] {
            for fits in [false, true] {
                let cache = Arc::new(LabelCache::new(budget));
                let index = LabelIndex::with_cache(Some(cache.clone()));
                for n in 1..=count {
                    index.insert(scope, id(1, n), &row);
                }
                let mut guard = index.state.write().unwrap();
                let state = &mut guard.active;
                assert!(state.settle(true));
                assert_eq!(state.repeated.len(), row.len());
                let next = id(1, count + 1);
                let id_cost = state.series.append_cost(next).0;
                let room = bytes * row.len() + id_cost - usize::from(!fits);
                let other = budget * 3 / 4 - cache.stats().eager_bytes - room;
                assert!(cache.resize(0, other));
                // Inspect the write-locked state before settle or demotion can
                // hide an allocation made without a reservation.
                assert!(state.reserve(id_cost + 64).is_some());
                state.insert(scope, next, pairs(&row));
                assert_eq!(state.overflowed, !fits);
                assert!(state.repeated.iter().all(|slot| match slot {
                    RepeatedPosting::Inline(_) => count == 4 && !fits,
                    RepeatedPosting::Packed { offsets, .. } =>
                        offsets.len() == count as usize + usize::from(fits),
                    RepeatedPosting::Bitmap { bits, .. } =>
                        count == 128 && fits && bits.len() == 129,
                }));
                if fits {
                    assert_eq!(cache.stats().eager_bytes, budget * 3 / 4);
                    assert!(state.settle(true));
                    assert_eq!(cache.stats().eager_bytes, other + state.heap_bytes());
                    assert_eq!(cache.measured_bytes(), other + state.heap_bytes());
                }
                drop(guard);
                drop(index);
                assert!(cache.resize(other, 0));
                assert_eq!(cache.stats().eager_bytes, 0);
                assert_eq!(cache.measured_bytes(), 0);
            }
        }
    }

    #[test]
    fn existing_bitmap_arrays_grow_only_after_the_whole_row_fits() {
        let budget = 1 << 20;
        let scope = ScopeId(1);
        let row = labels(&[("a", "v"), ("b", "v")]);
        for fits in [false, true] {
            let cache = Arc::new(LabelCache::new(budget));
            let index = LabelIndex::with_cache(Some(cache.clone()));
            for n in 1..=2048 {
                index.insert(scope, id(1, n), &row);
            }
            let mut guard = index.state.write().unwrap();
            let state = &mut guard.active;
            assert!(state.settle(true));
            let next = id(1, 2049);
            let id_cost = state.series.append_cost(next).0;
            // Both arrays need another 2048 u16s. Leave exactly enough
            // space or one byte less, including the next ID block.
            let growth = row.len() * 2048 * size_of::<u16>();
            let room = id_cost + growth - usize::from(!fits);
            let other = budget * 3 / 4 - cache.stats().eager_bytes - room;
            assert!(cache.resize(0, other));
            assert!(state.reserve(256 + id_cost).is_some());
            state.insert(scope, next, pairs(&row));
            assert_eq!(state.overflowed, !fits);
            assert_eq!(state.repeated.len(), row.len());
            for posting in &state.repeated {
                let RepeatedPosting::Bitmap { bits, .. } = posting else {
                    panic!("expected an existing bitmap");
                };
                assert_eq!(bits.len(), if fits { 2049 } else { 2048 });
            }
            if fits {
                assert_eq!(cache.stats().eager_bytes, other + state.heap_bytes());
                assert!(state.settle(true));
                assert_eq!(cache.measured_bytes(), other + state.heap_bytes());
            }
            assert!(cache.resize(other, 0));
        }
    }

    #[test]
    fn bitmap_preflight_includes_new_container_headers() {
        let mut posting = RepeatedPosting::Inline([0, 1 << 16, 2 << 16, 3 << 16]);
        posting.insert((3 << 16) + 1);
        // The fifth container doubles the header array and starts a u16 array.
        let next = 4 << 16;
        let cost = 4 * 40 + 4 * size_of::<u16>();
        assert_eq!(posting.promotion_cost(next), Some(cost));
        assert_eq!(posting.insert(next), cost as u64);
        assert_eq!(posting.promotion_cost(next + 1), None);
    }

    #[test]
    fn second_occurrences_reserve_the_slot_vector_before_doubling() {
        let budget = 64 << 10;
        let scope = ScopeId(1);
        let row: Vec<_> = (0..10)
            .map(|n| CanonicalLabel::new(format!("k{n}"), "v").unwrap())
            .collect();
        for fits in [false, true] {
            let cache = Arc::new(LabelCache::new(budget));
            let index = LabelIndex::with_cache(Some(cache.clone()));
            index.insert(scope, id(1, 1), &row);
            index.insert(scope, id(1, 2), &row[..8]);
            let mut guard = index.state.write().unwrap();
            let state = &mut guard.active;
            assert!(state.settle(true));
            assert_eq!(state.repeated.capacity(), 8);
            let room = 8 * size_of::<RepeatedPosting>() - usize::from(!fits);
            let other = budget * 3 / 4 - cache.stats().eager_bytes - room;
            assert!(cache.resize(0, other));
            assert!(state.reserve(64).is_some());
            state.insert(scope, id(1, 3), pairs(&row[8..]));
            assert_eq!(state.overflowed, !fits);
            assert_eq!(state.repeated.capacity(), if fits { 16 } else { 8 });
            assert_eq!(state.repeated.len(), if fits { 10 } else { 8 });
            if fits {
                assert_eq!(cache.stats().eager_bytes, other + state.heap_bytes());
                assert!(state.settle(true));
                drop(guard);
                for name in ["k8", "k9"] {
                    assert_eq!(
                        index.candidates(scope, &[vec![exact(name, "v")]]),
                        Some(vec![id(1, 1), id(1, 3)])
                    );
                }
            }
            assert!(cache.resize(other, 0));
        }
    }

    #[test]
    fn demotion_retires_writes_queued_after_the_drain() {
        let budget = 8192;
        let cache = Arc::new(LabelCache::new(budget));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        let scope = ScopeId(1);
        let row = labels(&[("job", "m")]);
        let next = MAX_PACKED as u64 + 1;
        for n in 1..next {
            index.insert(scope, id(1, n), &row);
        }
        // Pause the promoting writer after its empty drain. The next
        // writer must queue while the state lock is held.
        let mut guard = index.state.write().unwrap();
        let state = &mut guard.active;
        assert!(state.settle(true));
        index.insert(scope, id(1, next + 1), &row);
        assert_eq!(index.queued.lock().unwrap().len(), 1);
        let id_cost = state.series.append_cost(id(1, next)).0;
        let other = budget * 3 / 4 - cache.stats().eager_bytes - id_cost - 160;
        assert!(cache.resize(0, other));
        index.insert_after_drain(&mut guard, scope, id(1, next), &row);
        assert!(guard.active.overflowed);
        assert_eq!(cache.stats().demotions, 1);
        assert_eq!(cache.stats().eager_bytes, other);
        assert_eq!(cache.measured_bytes(), other);
        assert!(cache.resize(other, 0));
        // Even with the budget restored, a retired queue may never reopen.
        index.insert(scope, id(1, next + 2), &row);
        assert_eq!(index.queued.lock().unwrap().capacity(), 0);
        assert_eq!(cache.stats().eager_bytes, 0);
        assert_eq!(cache.measured_bytes(), 0);
        drop(guard);
        let terms = [vec![exact("job", "m")]];
        assert!(index.candidates(scope, &terms).is_none());
    }

    #[test]
    fn queued_new_columns_cannot_publish_a_partial_index() {
        let cache = Arc::new(LabelCache::new(4096));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        let scope = ScopeId(1);
        let row: Vec<_> = (0..24)
            .map(|n| CanonicalLabel::new(format!("k{n:02}"), "v").unwrap())
            .collect();
        let held = index.state.read().unwrap();
        index.insert(scope, id(1, 1), &row);
        assert_eq!(index.queued.lock().unwrap().len(), 1);
        drop(held);
        index.insert(scope, id(1, 2), &labels(&[("k00", "v")]));
        assert!(index.queued.lock().unwrap().is_empty());
        assert!(index
            .candidates(scope, &[vec![exact("k00", "v")]])
            .is_none());
        assert_eq!(cache.stats().demotions, 1);
        assert_eq!(cache.stats().eager_bytes, 0);
        assert_eq!(cache.measured_bytes(), 0);
    }

    #[test]
    fn short_postings_charge_only_slot_capacity_until_promotion() {
        const VALUES_PER_ROUND: usize = 1025;

        // A low-cardinality column must not pay for a second array after promotion.
        #[cfg(target_pointer_width = "64")]
        assert_eq!(size_of::<RepeatedPosting>(), 32);

        let cache = Arc::new(LabelCache::new(4 << 20));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        let scope = ScopeId(1);
        for round in 0..5 {
            for key in 0..VALUES_PER_ROUND {
                let n = (round * VALUES_PER_ROUND + key + 1) as u64;
                index.insert(scope, id(1, n), &labels(&[("pod", &key.to_string())]));
            }
            let state = &index.state.read().unwrap().active;
            let slots = &state.repeated;
            assert_eq!(slots.len(), if round == 0 { 0 } else { VALUES_PER_ROUND });
            for slot in slots {
                assert_eq!(matches!(slot, RepeatedPosting::Packed { .. }), round == 4);
            }
            let column = &state.scopes[&scope];
            let (name, values) = &column.names[0];
            assert_eq!(state.count(values, b"17"), (round + 1) as u64);
            // The fifth ordinal needs only eight u16 slots.
            let offset_bytes = if round == 4 {
                VALUES_PER_ROUND * FIRST_PACKED * size_of::<u16>()
            } else {
                0
            };
            let expected = series_allocations(&state.series)
                + state.slot_bounds.heap_bytes()
                + state.scopes.allocation_size()
                + column.buffer_bytes() as usize
                + name.len()
                + values.heap_bytes() as usize
                + slots.capacity() * size_of::<RepeatedPosting>()
                + offset_bytes;
            assert_eq!(state.heap_bytes(), expected);
            assert_eq!(cache.measured_bytes(), expected);
        }
        drop(index);
        assert_eq!(cache.measured_bytes(), 0);
        assert_eq!(cache.stats().eager_bytes, 0);
    }

    #[test]
    fn short_postings_intersect_and_exclude_through_promotion() {
        let scope = ScopeId(1);
        for count in [2, 3, 4, 5, 8, 9, 128, 129] {
            let index = LabelIndex::new();
            for n in 1..=2 * count {
                let group = if n <= count { "a" } else { "b" };
                let zone = if n % 2 == 0 { "east" } else { "west" };
                let row = labels(&[("group", group), ("zone", zone)]);
                index.insert(scope, id(1, n), &row);
            }
            let east = (1..=count).filter(|n| n % 2 == 0).map(|n| id(1, n));
            let west = (1..=count).filter(|n| n % 2 != 0).map(|n| id(1, n));
            let both = vec![exact("group", "a"), exact("zone", "east")];
            let except = vec![
                exact("group", "a"),
                LabelTerm::Exclude {
                    name: b"zone",
                    value: b"east",
                },
            ];
            assert_eq!(index.candidates(scope, &[both]), Some(east.collect()));
            assert_eq!(index.candidates(scope, &[except]), Some(west.collect()));
        }
    }

    #[test]
    fn exact_intersections_agree_with_bitmap_evaluation_across_posting_sizes() {
        let index = LabelIndex::new();
        let scope = ScopeId(3);
        for n in 1..=400 {
            let pod = if (100..=200).contains(&n) {
                "blue"
            } else {
                "red"
            };
            let zone = if n % 2 == 0 { "east" } else { "west" };
            let rack = if n % 4 == 0 { "r1" } else { "r2" };
            let row = labels(&[("pod", pod), ("rack", rack), ("zone", zone)]);
            index.insert(scope, id(1, n), &row);
        }
        let state = &index.state.read().unwrap().active;
        let column = &state.scopes[&scope];
        // The smaller posting includes ordinals both below and above the
        // packed "blue" list. The zone posting is a non-universal bitmap.
        let mut terms = vec![
            exact("pod", "blue"),
            exact("rack", "r1"),
            exact("zone", "east"),
        ];
        for _ in 0..terms.len() {
            assert!(state.exact_postings(column, &terms).is_some());
            let mut direct = Vec::new();
            state
                .append_candidates(
                    column,
                    std::slice::from_ref(&terms),
                    &mut direct,
                    &mut |_| true,
                )
                .unwrap();
            let reference = state.clause(column, &terms).unwrap();
            assert!(direct
                .iter()
                .copied()
                .eq(reference.iter().map(|n| id(1, u64::from(n) + 1))));
            assert!(direct
                .iter()
                .copied()
                .eq((100..=200).step_by(4).map(|n| id(1, n))));
            terms.rotate_left(1);
        }
        let broad = [exact("pod", "red"), exact("zone", "west")];
        assert!(state.exact_postings(column, &broad).is_none());
    }

    #[test]
    fn packed_offsets_cross_container_boundaries_then_promote_without_truncation() {
        let base = (1 << 16) - 2;
        let mut posting = RepeatedPosting::Inline([base, base + 1, base + 2, base + 3]);
        let last = base + u32::from(u16::MAX);
        assert_eq!(posting.promotion_cost(last), Some(16));
        assert_eq!(posting.insert(last), 16);
        assert_eq!(posting.promotion_cost(last), None);
        assert_eq!(posting.insert(last), 0);
        let RepeatedPosting::Packed { offsets, .. } = &posting else {
            panic!("the final u16 offset should fit");
        };
        assert_eq!(offsets, &[0, 1, 2, 3, u16::MAX]);
        // Two containers, each with the minimum capacity of four u16s.
        let bitmap_bytes = 4 * 40 + 2 * 4 * 2;
        assert_eq!(posting.promotion_cost(last + 1), Some(bitmap_bytes));
        assert_eq!(posting.insert(last + 1), (bitmap_bytes - 16) as u64);
        let RepeatedPosting::Bitmap { bits, .. } = posting else {
            panic!("an offset above u16::MAX must promote");
        };
        assert!(bits
            .iter()
            .eq([base, base + 1, base + 2, base + 3, last, last + 1]));
    }

    #[test]
    fn packed_lookup_preserves_scope_queued_candidates_and_sorted_unique_ids() {
        let index = LabelIndex::new();
        let scope = ScopeId(7);
        let other = ScopeId(8);
        let row = labels(&[("pod", "blue")]);
        let read = || {
            index
                .candidates(scope, &[vec![exact("pod", "blue")]])
                .unwrap()
        };
        for n in [6, 3, 1, 4, 2, 2, 5, 7] {
            index.insert(scope, id(1, n), &row);
        }
        let held = index.state.read().unwrap();
        index.insert(other, id(2, 1), &row);
        index.insert(scope, id(1, 9), &labels(&[("pod", "green")]));
        drop(held);
        assert!(read().into_iter().eq((1..=7).chain([9]).map(|n| id(1, n))));
        index.insert(scope, id(1, 8), &row);
        assert!(read().into_iter().eq((1..=8).map(|n| id(1, n))));
        assert_eq!(
            index.candidates(other, &[vec![exact("pod", "blue")]]),
            Some(vec![id(2, 1)])
        );
    }

    #[test]
    fn promotion_replays_sparse_ordinals_and_ignores_duplicates() {
        let ids = [0, 1 << 16, 2 << 16, 3 << 16, MANY - 1];
        let mut posting = RepeatedPosting::Inline([ids[0], ids[1], MANY, MANY]);
        for &ordinal in &ids[1..4] {
            assert_eq!(posting.insert(ordinal), 0);
            assert_eq!(posting.insert(ordinal), 0);
        }
        assert!(matches!(posting, RepeatedPosting::Inline(_)));
        let bytes = 8 * 40 + 5 * 4 * 2;
        assert_eq!(posting.promotion_cost(ids[3]), None);
        assert_eq!(posting.promotion_cost(ids[4]), Some(bytes as usize));
        assert_eq!(posting.insert(ids[4]), bytes);
        assert_eq!(posting.insert(ids[4]), 0);
        let RepeatedPosting::Bitmap { bits, .. } = posting else {
            panic!("fifth ordinal did not promote");
        };
        assert!(bits.iter().eq(ids));
    }

    #[test]
    fn bitmap_accounting_stops_at_bitset_size_and_tracks_new_containers() {
        let (mut posting, bytes) = RepeatedPosting::bitmap(0..4096);
        assert!(bytes >= 8192);
        assert_eq!(posting.insert(4096), 0);
        assert_eq!(posting.insert(4096), 0);
        let next = posting.insert(1 << 16);
        assert!(next > 0);
        for group in 2..=3 {
            assert_eq!(posting.insert(group << 16), next);
        }
        assert!(posting.insert(4 << 16) > next);
        let RepeatedPosting::Bitmap { bits, .. } = posting else {
            panic!("expected bitmap")
        };
        assert_eq!(bits.len(), 4101);
    }

    #[test]
    fn queued_rows_cross_generations_without_leaking_ordinals_or_partial_results() {
        let cache = Arc::new(LabelCache::new(256 << 10));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        index.set_generation_rows(2);
        let scope = ScopeId(1);
        let other = ScopeId(2);
        let row = |pod| labels(&[("__name__", "up"), ("pod", pod)]);
        let a = id(3, 10);
        let b = id(1, SeriesId::MAX_LOCAL_ID);
        let c = id(2, 4);
        index.insert(scope, a, &row("old"));
        index.insert(other, c, &row("old"));
        let old = index.state.read().unwrap();
        index.insert(scope, b, &row("new"));
        index.insert(scope, a, &row("old")); // retry
        index.insert(scope, c, &row("third"));
        assert_eq!(old.active.series.get(0), Some(a));
        assert_eq!(index.queued.lock().unwrap().len(), 3);
        drop(old);
        let metric = |max| index.bounded_metric_candidates(scope, b"up", max, || panic!("demoted"));
        let all = [vec![exact("__name__", "up")]];
        assert_eq!(metric(3), None);
        assert_eq!(metric(4), Some(vec![b, c, a]));
        assert_eq!(index.candidates_if(scope, &all, |n| n <= 3), None);
        index.insert(other, id(0, 42), &row("new"));
        let guard = index.state.read().unwrap();
        assert_eq!(
            guard
                .iter()
                .map(|g| g.series.get(0).unwrap())
                .collect::<Vec<_>>(),
            [a, b, c]
        );
        assert_eq!(guard.stats().heap_bytes as usize, cache.measured_bytes());
        assert!(cache.stats().eager_bytes >= cache.measured_bytes());
        drop(guard);
        assert_eq!(metric(3), None);
        assert_eq!(metric(4), Some(vec![b, c, a]));
        assert_eq!(index.candidates_if(scope, &all, |n| n <= 3), None);
        assert_eq!(
            index.candidates_if(scope, &all, |n| n <= 4),
            Some(vec![b, c, a])
        );
        assert_eq!(
            index.candidates(scope, &[vec![exact("pod", "old")]]),
            Some(vec![a])
        );
        assert_eq!(
            index.candidates(other, &[vec![exact("pod", "old")]]),
            Some(vec![c])
        );
        let either = [
            vec![
                exact("__name__", "up"),
                LabelTerm::Exclude {
                    name: b"pod",
                    value: b"third",
                },
            ],
            vec![LabelTerm::Require {
                name: b"pod",
                values: ValueSelector::Matching(&Prefix(b"th")),
            }],
        ];
        assert_eq!(index.candidates(scope, &either), Some(vec![b, c, a]));
        assert_eq!(index.candidates_if(scope, &either, |n| n <= 3), None);
        drop(index);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }

    #[test]
    fn a_failed_rollover_retires_all_generations_and_releases_their_charges() {
        for completed in [1, 2, 3] {
            let budget = 128 << 10;
            let cache = Arc::new(LabelCache::new(budget));
            let index = LabelIndex::with_cache(Some(cache.clone()));
            index.set_generation_rows(1);
            let row = labels(&[("__name__", "up")]);
            for n in 1..=completed {
                index.insert(ScopeId(1), id(1, n), &row);
            }
            assert_eq!(index.stats().series, completed);
            let other = budget * 3 / 4 - cache.stats().eager_bytes;
            assert!(cache.resize(0, other));
            index.insert(ScopeId(1), id(1, completed + 1), &row);
            assert_eq!(index.stats(), LabelIndexStats::default());
            assert_eq!(cache.stats().demotions, 1);
            assert_eq!(
                (cache.stats().eager_bytes, cache.measured_bytes()),
                (other, other)
            );
            assert!(cache.resize(other, 0));
            assert_eq!(
                index.candidates(ScopeId(1), &[vec![exact("__name__", "up")]]),
                None
            );
            assert_eq!(
                index.bounded_metric_candidates(ScopeId(1), b"up", 10, || Some(vec![id(1, 9)])),
                Some(vec![id(1, 9)])
            );
        }
    }

    #[test]
    fn a_value_carried_by_one_series_stays_compact() {
        let index = LabelIndex::new();
        let series = 100_000u64;
        for n in 0..series {
            let labels = labels(&[
                ("__name__", "requests_total"),
                ("job", "api"),
                ("pod", &format!("api-{n:08}")),
            ]);
            index.insert(ScopeId(1), id((n % 128) as u16, 1 + n / 128), &labels);
        }
        let stats = index.stats();
        let generations = series.div_ceil(GENERATION_ROWS as u64);
        assert_eq!(
            (stats.series, stats.postings),
            (series, series + 2 * generations)
        );
        assert_eq!(stats.entries, 3 * series);
        let state = index.state.read().unwrap();
        assert_eq!(state.sealed.len(), 1);
        assert_eq!(state.sealed[0].series.get(0), Some(id(0, 1)));
        assert_eq!(state.active.series.get(0), Some(id(0, 513)));
        drop(state);
        // 12 value bytes, 4 for a narrow ID, and about 14 for the posting and its hash slot.
        let per_series = stats.heap_bytes / series;
        assert!(per_series < 64, "{per_series} heap bytes per series");
        assert_eq!(
            index.candidates(ScopeId(1), &[vec![exact("pod", "api-00012345")]]),
            Some(vec![id((12_345 % 128) as u16, 1 + 12_345 / 128)])
        );
    }

    // The packed 512-row table crosses 22 KiB, but fits below the original
    // 24 KiB threshold. Exercise both sides at the same cardinality.
    const CONSTRAINED: usize = 88 << 10;

    fn task(n: u64) -> Vec<CanonicalLabel> {
        labels(&[
            ("id", &format!("task-{n:016}")),
            ("job", if n % 2 == 0 { "api" } else { "db" }),
        ])
    }

    fn tasks(budget: Option<usize>) -> LabelIndex {
        let index = LabelIndex::with_cache(budget.map(|b| Arc::new(LabelCache::new(b))));
        for n in 1..=512 {
            index.insert(ScopeId(1), id(1, n), &task(n));
        }
        index
    }

    fn compacted(index: &LabelIndex, scope: ScopeId, name: &[u8]) -> bool {
        let state = &index.state.read().unwrap().active;
        matches!(
            state.scopes[&scope].values(&state.hasher, name),
            Some(LabelValues::Compact(_))
        )
    }

    #[test]
    fn shared_pressure_counts_resident_buffers_and_ignores_pending_charges() {
        let budget = 184 << 10;
        let index = tasks(Some(budget));
        let cache = index.cache.clone().unwrap();
        let heap = index.stats().heap_bytes as usize;
        let reserved = cache.stats().eager_bytes;
        assert!(heap < budget / 4 && reserved > budget / 4);

        // Counting the other tablet's reservation would cause a false alarm.
        let other = LabelIndex::with_cache(Some(cache.clone()));
        let mut next = 1;
        while heap + cache.stats().eager_bytes - reserved < budget / 4 {
            let n = next;
            assert!(
                n < 512,
                "heap={heap} reserved={reserved} actual={}",
                cache.stats().eager_bytes
            );
            other.insert(ScopeId(2), id(2, n), &task(n));
            next += 1;
        }
        assert!(heap + cache.stats().eager_bytes - reserved >= budget / 4);
        assert!(heap + (other.stats().heap_bytes as usize) < budget / 4);
        assert_eq!(
            cache.measured_bytes(),
            heap + other.stats().heap_bytes as usize
        );

        let scope = ScopeId(1);
        index.insert(scope, id(1, 513), &task(513));
        assert!(!compacted(&index, scope, b"id"));
        let prefix = Prefix(b"task-0000000000000001");
        let terms = [vec![LabelTerm::Require {
            name: b"id",
            values: ValueSelector::Matching(&prefix),
        }]];
        assert_eq!(index.candidates(scope, &terms), Some(vec![id(1, 1)]));

        // Once both tablets have grown, their combined size warrants early
        // compaction even though neither alone reaches the threshold.
        for n in next..=512 {
            other.insert(ScopeId(2), id(2, n), &task(n));
        }
        assert!(2 * heap >= budget / 4, "heap={heap} reserved={reserved}");
        assert!(!compacted(&other, ScopeId(2), b"id"));
        other.insert(ScopeId(2), id(2, 513), &task(513));
        assert!(compacted(&other, ScopeId(2), b"id"));
        assert_eq!(cache.stats().demotions, 0);
    }

    #[test]
    fn repeated_payloads_reconcile_on_an_early_reservation_miss() {
        let budget = 192 << 10;
        let index = tasks(Some(budget));
        let cache = index.cache.as_ref().unwrap();
        let scope = ScopeId(1);
        index.insert(scope, id(1, 513), &task(512));
        let repeated = labels(&[("job", &"x".repeat(2048))]);
        let mut previous = cache.stats().eager_bytes;
        let mut reconciled = false;
        for n in 514..=590 {
            index.insert(scope, id(1, n), &repeated);
            let current = cache.stats().eager_bytes;
            if current < previous {
                reconciled = true;
                break;
            }
            previous = current;
        }
        assert!(reconciled);
        assert!(index.stats().heap_bytes < (budget / 4) as u64);
        assert_eq!(cache.stats().demotions, 0);
        assert!(!compacted(&index, scope, b"id"));
    }

    #[test]
    fn compact_reconciles_at_the_shared_threshold_or_before_demotion() {
        let budget = 192 << 10;
        for early in [true, false] {
            let index = tasks(Some(budget));
            let cache = index.cache.clone().unwrap();
            let before = index.stats().heap_bytes as usize;
            // Either the measured pool reaches exactly one quarter, or only
            // the incoming reservation would exceed the eager limit.
            let (other, cost) = if early {
                (budget / 4 - before, 1)
            } else {
                (0, budget * 3 / 4 - before + 1)
            };
            assert!(cache.resize(0, other));
            index.state.write().unwrap().active.reserve(cost).unwrap();
            assert!(compacted(&index, ScopeId(1), b"id"));
            let after = index.stats().heap_bytes as usize;
            assert!(after < before);
            assert_eq!(cache.stats().eager_bytes, other + after + cost);
            assert_eq!(cache.measured_bytes(), other + after);
            assert!(!cache.under_pressure());
            drop(index);
            assert!(cache.resize(other, 0));
            assert_eq!(cache.stats().eager_bytes, 0);
            assert_eq!(cache.measured_bytes(), 0);
        }
    }

    #[test]
    fn pressure_after_sealing_can_compact_a_prior_dictionary_without_losing_a_branch() {
        let cache = Arc::new(LabelCache::new(256 << 10));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        index.set_generation_rows(512);
        let scope = ScopeId(1);
        for n in 1..=513 {
            index.insert(scope, id(1, n), &task(n));
        }
        assert_eq!(index.state.read().unwrap().next_compaction, 0);
        let held = 64 << 10;
        assert!(cache.resize(0, held));
        for n in 514..=1025 {
            index.insert(scope, id(1, n), &task(n));
        }
        assert_eq!(index.state.read().unwrap().next_compaction, 1);
        assert_eq!(
            index.stats().heap_bytes as usize + held,
            cache.measured_bytes()
        );
        let term = exact("id", "task-0000000000000001");
        assert!(index
            .candidates(scope, &[vec![term]])
            .unwrap()
            .contains(&id(1, 1)));
        let prefix = Prefix(b"task-");
        let terms = [
            vec![exact("job", "api")],
            vec![LabelTerm::Require {
                name: b"id",
                values: ValueSelector::Matching(&prefix),
            }],
        ];
        assert!(index.candidates(scope, &terms).is_none());
        assert!(cache.resize(held, 0));
        drop(index);
        assert_eq!(cache.stats().eager_bytes, 0);
    }

    #[test]
    fn pressure_compacts_only_the_high_cardinality_dictionary() {
        for budget in [None, Some(4 << 20), Some(96 << 10), Some(CONSTRAINED)] {
            let index = tasks(budget);
            let scope = ScopeId(1);
            let before = index.stats().heap_bytes;
            assert!(
                before >= (CONSTRAINED / 4) as u64 && before < 24 << 10,
                "{before}"
            );
            assert!(!compacted(&index, scope, b"id"));
            // Reuse the most recent value when switching representations.
            index.insert(scope, id(1, 513), &task(512));
            assert_eq!(compacted(&index, scope, b"id"), budget == Some(CONSTRAINED));
            assert!(!compacted(&index, scope, b"job"));
            let stats = index.stats();
            assert_eq!(
                (stats.series, stats.entries, stats.postings),
                (513, 1026, 514)
            );
            if budget == Some(CONSTRAINED) {
                assert!(
                    stats.heap_bytes < before,
                    "{before} -> {}",
                    stats.heap_bytes
                );
            }
            let by_id = index
                .candidates(scope, &[vec![exact("id", "task-0000000000000512")]])
                .unwrap();
            let expected = {
                let state = &index.state.read().unwrap().active;
                let tag = |n| fingerprint(&state.hasher, format!("task-{n:016}").as_bytes());
                let target = tag(512u64);
                (1..=513)
                    .filter(|&n| n >= 512 || (budget == Some(CONSTRAINED) && tag(n) == target))
                    .map(|n| id(1, n))
                    .collect::<Vec<_>>()
            };
            assert_eq!(by_id, expected);
            let api = index
                .candidates(scope, &[vec![exact("job", "api")]])
                .unwrap();
            assert_eq!(api.len(), 257);
            assert!(api.contains(&id(1, 513)));
            if let Some(cache) = index.cache.clone() {
                assert_eq!(cache.stats().demotions, 0);
                assert!(cache.stats().eager_bytes <= cache.stats().budget * 3 / 4);
                drop(index);
                assert_eq!(cache.stats().eager_bytes, 0);
            }
        }
    }

    #[test]
    fn compact_postings_keep_collisions_queued_writes_and_scope_isolation() {
        let index = tasks(Some(CONSTRAINED));
        let scope = ScopeId(1);
        index.insert(scope, id(1, 513), &task(513));
        // Model two different original values whose fingerprints collide.
        // Preserve both postings while one grows inline and then promotes.
        let value = "task-0000000000000001";
        {
            let mut guard = index.state.write().unwrap();
            let state = &mut guard.active;
            let IndexState { scopes, hasher, .. } = state;
            let names = scopes.get_mut(&scope).unwrap();
            let at = names.find_name(hasher, b"id").unwrap();
            let LabelValues::Compact(table) = &mut names.names[at as usize].1 else {
                panic!("missing compact table");
            };
            let key = fingerprint(hasher, value.as_bytes());
            table.insert_unique(hasher.hash_one(key), (key, 1), |row| hasher.hash_one(row.0));
        }
        let read = || {
            index
                .candidates(scope, &[vec![exact("id", value)]])
                .unwrap()
        };
        let held = index.state.read().unwrap();
        index.insert(scope, id(1, 514), &task(1));
        drop(held);
        assert!(read().contains(&id(1, 514)));
        index.insert(ScopeId(2), id(2, 1), &task(1));
        let inline = read();
        for n in [1, 2, 514] {
            assert!(inline.contains(&id(1, n)));
        }
        for n in 515..=517 {
            index.insert(scope, id(1, n), &task(1));
        }
        let found = read();
        for n in [1, 2, 514, 515, 516, 517] {
            assert!(found.contains(&id(1, n)));
        }
        assert!(!found.contains(&id(2, 1)));
        assert!(!compacted(&index, ScopeId(2), b"id"));
        let any = [value.as_bytes().to_vec(), b"task-0000000000000513".to_vec()];
        let selected = index
            .candidates(
                scope,
                &[vec![
                    LabelTerm::Require {
                        name: b"id",
                        values: ValueSelector::AnyOf(&any),
                    },
                    LabelTerm::Exclude {
                        name: b"job",
                        value: b"api",
                    },
                ]],
            )
            .unwrap();
        for n in [1, 513, 514] {
            assert!(selected.contains(&id(1, n)));
        }
        assert!(!selected.contains(&id(1, 2)));
        let excluded = index
            .candidates(
                scope,
                &[vec![
                    exact("job", "api"),
                    LabelTerm::Exclude {
                        name: b"id",
                        value: value.as_bytes(),
                    },
                ]],
            )
            .unwrap();
        assert!(excluded.contains(&id(1, 2)));
    }

    #[test]
    fn compact_predicate_cannot_drop_a_disjunction_branch() {
        let index = tasks(Some(CONSTRAINED));
        let scope = ScopeId(1);
        index.insert(scope, id(1, 513), &task(513));
        let prefix = Prefix(b"task-");
        let predicate = || LabelTerm::Require {
            name: b"id",
            values: ValueSelector::Matching(&prefix),
        };
        assert!(index.candidates(scope, &[vec![predicate()]]).is_none());
        assert!(index
            .candidates(scope, &[vec![exact("job", "api")], vec![predicate()]])
            .is_none());
        let restricted = index.candidates(scope, &[vec![predicate(), exact("job", "db")]]);
        assert_eq!(
            restricted,
            index.candidates(scope, &[vec![exact("job", "db")]])
        );
        assert_eq!(restricted.unwrap().len(), 257);
    }

    #[test]
    fn compact_equality_survives_growth_then_uses_versioned_hot_postings() {
        use crate::ids::{OriginSeq, SlotRange, TabletId};
        use crate::series::{ReplicaSeriesDirectory, SeriesDef};

        let scope = ScopeId(1);
        let cache = Arc::new(LabelCache::new(CONSTRAINED));
        let mut dir = ReplicaSeriesDirectory::with_label_cache(
            TabletId(1),
            SlotRange::new(0, 3).unwrap(),
            Some(cache.clone()),
        );
        let add = |dir: &mut ReplicaSeriesDirectory, n, task_number| {
            let def = SeriesDef::new(scope, id(1, n), task(task_number), OriginSeq::ZERO).unwrap();
            dir.apply_series_def(def).unwrap();
        };
        for n in 1..=1025 {
            add(&mut dir, n, n);
        }
        let read = |dir: &ReplicaSeriesDirectory| {
            dir.label_candidates(scope, &[vec![exact("id", "task-0000000000000001")]])
                .unwrap()
        };
        assert!(read(&dir).contains(&id(1, 1)));
        assert_eq!(cache.stats().misses, 0);
        assert_eq!(cache.stats().demotions, 0);

        // Another tablet claims the rest of the eager budget. The new ID
        // block at row 1025 has already reconciled its reservation.
        let other = CONSTRAINED * 3 / 4 - cache.stats().eager_bytes;
        assert!(cache.resize(0, other));
        add(&mut dir, 1026, 1026);
        assert_eq!(cache.stats().demotions, 1);
        assert!(cache.resize(other, 0));
        assert_eq!(cache.stats().eager_bytes, 0);
        assert_eq!(cache.measured_bytes(), 0);
        assert_eq!(read(&dir), vec![id(1, 1)]);
        assert_eq!(read(&dir), vec![id(1, 1)]);
        assert_eq!(cache.stats().hits, 1);
        let pinned = dir.clone();
        add(&mut dir, 1027, 1);
        assert_eq!(read(&dir), vec![id(1, 1), id(1, 1027)]);
        assert_eq!(read(&pinned), vec![id(1, 1)]);
        assert_eq!(cache.stats().hits, 2);
        assert!(cache.stats().hot_bytes <= CONSTRAINED / 4);
    }

    #[test]
    #[ignore = "manual comparison of one tablet under two shared cache loads"]
    fn churn_label_index_slice() {
        // Mean tablet population before the expiry probe. Hold other tenants'
        // charge fixed so that pressure does not depend on scheduling.
        let budget = 4 << 20;
        for (rows, groups) in [(5157u64, 126), (14063, 91)] {
            for reserved in [0, budget / 2] {
                let cache = Arc::new(LabelCache::new(budget));
                assert!(cache.resize(0, reserved));
                let index = LabelIndex::with_cache(Some(cache.clone()));
                let scope = ScopeId(1);
                for n in 0..rows {
                    let key = n * 64 + n % 61;
                    let row = labels(&[
                        ("__name__", "dashboard_requests_total"),
                        ("id", &key.to_string()),
                        ("instance", &(key % groups).to_string()),
                        ("namespace", &(key % 4).to_string()),
                    ]);
                    index.insert(scope, id(1, n + 1), &row);
                }
                assert_eq!(compacted(&index, scope, b"id"), reserved != 0);
                assert!(!compacted(&index, scope, b"instance"));
                assert_eq!(cache.stats().demotions, 0);
                let mut candidates = 0;
                for n in (0..rows).step_by(17) {
                    let key = (n * 64 + n % 61).to_string();
                    let ids = index.candidates(scope, &[vec![exact("id", &key)]]).unwrap();
                    assert!(ids.contains(&id(1, n + 1)));
                    candidates += ids.len();
                }
                eprintln!(
                    "rows={rows} reserved={reserved} heap={} eager={} candidates={candidates}",
                    index.stats().heap_bytes,
                    cache.stats().eager_bytes - reserved
                );
                drop(index);
                assert!(cache.resize(reserved, 0));
                assert_eq!(cache.stats().eager_bytes, 0);
            }
        }
    }

    #[derive(Clone, Debug)]
    enum Term {
        Eq(usize, usize),
        AnyOf(usize, Vec<usize>),
        Prefix(usize, usize),
        Exclude(usize, usize),
    }

    const NAMES: [&str; 4] = ["__name__", "job", "instance", "zone"];
    const VALUES: [&str; 5] = ["a", "ab", "b", "ba", "c"];

    struct Starts(&'static str);

    impl ValuePredicate for Starts {
        fn accepts(&self, value: &[u8]) -> bool {
            value.starts_with(self.0.as_bytes())
        }
    }

    fn term() -> impl Strategy<Value = Term> {
        let name = 0..NAMES.len();
        let value = 0..VALUES.len();
        prop_oneof![
            (name.clone(), value.clone()).prop_map(|(n, v)| Term::Eq(n, v)),
            (name.clone(), prop::collection::vec(value.clone(), 0..3))
                .prop_map(|(n, v)| Term::AnyOf(n, v)),
            (name.clone(), value.clone()).prop_map(|(n, v)| Term::Prefix(n, v)),
            (name, value).prop_map(|(n, v)| Term::Exclude(n, v)),
        ]
    }

    fn holds(term: &Term, labels: &[CanonicalLabel]) -> bool {
        let value = |n: usize| {
            labels
                .iter()
                .find(|l| l.name == NAMES[n])
                .map(|l| l.value.as_str())
        };
        match term {
            Term::Eq(n, v) => value(*n) == Some(VALUES[*v]),
            Term::AnyOf(n, vs) => value(*n).is_some_and(|x| vs.iter().any(|v| VALUES[*v] == x)),
            Term::Prefix(n, v) => value(*n).is_some_and(|x| x.starts_with(VALUES[*v])),
            Term::Exclude(n, v) => value(*n) != Some(VALUES[*v]),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn candidates_cover_every_matching_series(
            series in prop::collection::vec(
                (0u32..2, prop::collection::vec(prop::option::of(0..VALUES.len()), NAMES.len())),
                0..80,
            ),
            clauses in prop::collection::vec(prop::collection::vec(term(), 1..4), 1..3),
            reinsert in any::<bool>(),
            rows in prop_oneof![Just(GENERATION_ROWS), 1usize..=16],
        ) {
            let index = LabelIndex::new();
            index.set_generation_rows(rows);
            let mut defs = Vec::new();
            for (n, (scope, values)) in series.iter().enumerate() {
                let labels: Vec<CanonicalLabel> = NAMES
                    .iter()
                    .zip(values)
                    .filter_map(|(name, v)| v.map(|v| CanonicalLabel::new(*name, VALUES[v]).unwrap()))
                    .collect();
                let sid = id((n % 3) as u16, 1 + (n as u64 * 7919) % 1000);
                index.insert(ScopeId(*scope), sid, &labels);
                if reinsert {
                    index.insert(ScopeId(*scope), sid, &labels);
                }
                defs.push((ScopeId(*scope), sid, labels));
            }
            let anyof: Vec<Vec<Vec<u8>>> = clauses
                .iter()
                .flatten()
                .map(|t| match t {
                    Term::AnyOf(_, vs) => vs.iter().map(|v| VALUES[*v].as_bytes().to_vec()).collect(),
                    _ => Vec::new(),
                })
                .collect();
            let prefixes: Vec<Starts> = clauses
                .iter()
                .flatten()
                .map(|t| match t {
                    Term::Prefix(_, v) => Starts(VALUES[*v]),
                    _ => Starts(""),
                })
                .collect();
            let mut slot = 0;
            let lowered: Vec<Vec<LabelTerm<'_>>> = clauses
                .iter()
                .map(|terms| {
                    terms
                        .iter()
                        .map(|t| {
                            let at = slot;
                            slot += 1;
                            match t {
                                Term::Eq(n, v) => exact(NAMES[*n], VALUES[*v]),
                                Term::AnyOf(n, _) => LabelTerm::Require {
                                    name: NAMES[*n].as_bytes(),
                                    values: ValueSelector::AnyOf(&anyof[at]),
                                },
                                Term::Prefix(n, _) => LabelTerm::Require {
                                    name: NAMES[*n].as_bytes(),
                                    values: ValueSelector::Matching(&prefixes[at]),
                                },
                                Term::Exclude(n, v) => LabelTerm::Exclude {
                                    name: NAMES[*n].as_bytes(),
                                    value: VALUES[*v].as_bytes(),
                                },
                            }
                        })
                        .collect()
                })
                .collect();
            for scope in [ScopeId(0), ScopeId(1)] {
                let found = index.candidates(scope, &lowered);
                let restricted = clauses
                    .iter()
                    .all(|terms| terms.iter().any(|t| !matches!(t, Term::Exclude(..))));
                prop_assert_eq!(found.is_some(), restricted);
                let Some(found) = found else { continue };
                prop_assert!(found.windows(2).all(|w| w[0] < w[1]));
                for (def_scope, sid, labels) in &defs {
                    let matches = clauses
                        .iter()
                        .any(|terms| terms.iter().all(|t| holds(t, labels)));
                    if *def_scope == scope && matches {
                        prop_assert!(found.binary_search(sid).is_ok());
                    }
                }
                for sid in &found {
                    prop_assert!(defs.iter().any(|(s, d, _)| s == &scope && d == sid));
                }
            }
        }
    }

    #[test]
    fn paged_label_generations_compact_to_bounded_runs_intersect_and_prune_by_slot_bounds() {
        let cache = Arc::new(LabelCache::new(16 << 20));
        let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
        index.set_generation_rows(16);
        let scope = ScopeId(1);
        // 24 retired waves (each 16 series across 4 slots -> local 1..=96 per slot),
        // followed by 1 active wave (16 series -> local 97..=100 per slot).
        let mut all_expected = Vec::new();
        for wave in 0..25u64 {
            for i in 0..16u64 {
                let slot = (i % 4) as u16;
                let local = wave * 4 + (i / 4) + 1;
                let sid = id(slot, local);
                let inst = format!("inst-{}", i % 4);
                let pod = format!("pod-w{wave}-{}", i % 2);
                let row = labels(&[
                    ("__name__", "http_requests_total"),
                    ("instance", &inst),
                    ("pod", &pod),
                    ("series_id", &format!("{}", i % 4)),
                ]);
                index.insert(scope, sid, &row);
                all_expected.push((wave, i, sid));
            }
            while let Some(plan) = index.page_plan() {
                assert!(plan.publish(page_writer()).unwrap());
                let st = index.stats();
                assert!(
                    st.paged_images <= MAX_LABEL_RUNS as u64,
                    "paged_images {} exceeded MAX_LABEL_RUNS {}",
                    st.paged_images,
                    MAX_LABEL_RUNS
                );
                assert_eq!(cache.measured_bytes(), st.heap_bytes as usize);
            }
        }
        let st = index.stats();
        assert!(st.paged_images >= 1 && st.paged_images <= MAX_LABEL_RUNS as u64);
        assert_eq!(st.series, 25 * 16);

        // Multi-term intersection inside merged pages narrows to exact wave+slot matches.
        let multi = [vec![
            exact("__name__", "http_requests_total"),
            exact("instance", "inst-0"),
            exact("pod", "pod-w5-0"),
            exact("series_id", "0"),
        ]];
        let got_multi = index.candidates(scope, &multi).unwrap();
        let expected_multi: Vec<SeriesId> = all_expected
            .iter()
            .filter(|&&(w, i, _)| w == 5 && i % 4 == 0 && i % 2 == 0)
            .map(|&(_, _, s)| s)
            .collect();
        assert_eq!(got_multi, expected_multi);

        // Disjoint SlotLocalBounds covering ONLY active wave 24 skips retired images
        // and returns ONLY active wave IDs (zero retired candidates leaked).
        let mut active_bounds = crate::parts::SlotLocalBounds::new();
        for &(w, _, sid) in &all_expected {
            if w == 24 {
                active_bounds.record(sid);
            }
        }
        let before_stats = label_page_query_stats();
        let bounded = index
            .bounded_metric_candidates_for_bounds(
                scope,
                b"http_requests_total",
                128,
                Some(&active_bounds),
                || panic!("not demoted"),
            )
            .unwrap();
        let after_stats = label_page_query_stats();
        assert!(
            after_stats.skipped_by_bounds > before_stats.skipped_by_bounds,
            "expected disjoint retired images to be skipped by SlotLocalBounds"
        );
        let mut expected_active: Vec<SeriesId> = all_expected
            .iter()
            .filter(|&&(w, _, _)| w == 24)
            .map(|&(_, _, s)| s)
            .collect();
        expected_active.sort_unstable();
        assert_eq!(bounded, expected_active);

        // Returning old ID from wave 0 widens its slot's bounds and MUST be found!
        let returning_id = all_expected[0].2;
        active_bounds.record(returning_id);
        let with_returning = index
            .candidates_if_bounds(
                scope,
                &[vec![
                    exact("__name__", "http_requests_total"),
                    exact("pod", "pod-w0-0"),
                    exact("series_id", "0"),
                ]],
                Some(&active_bounds),
                |_| true,
            )
            .unwrap();
        assert!(
            with_returning.contains(&returning_id),
            "returning old ID must never be pruned by SlotLocalBounds"
        );

        drop(index);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }

    #[test]
    fn merged_label_pages_widen_ordinals_past_u16_boundary() {
        // Under cold-cold left merge + active generation isolation (A-Zero-3):
        //   1. Write 7 generations of 36,000 rows -> oldest 4 fold into a 144,000-row
        //      u32 page while keeping 3 recent 36,000-row u16 generations isolated.
        //   2. Retune to 16,384 rows/gen and write 7 more generations -> creates a
        //      second u32 cold page (68,768 rows) alongside the first (216,000 rows).
        //   3. Write 1 final 16,384-row generation -> re-merges BOTH u32 cold pages
        //      (base_ordinal 0 and 216,000) + two u16 cold pages into a single
        //      333,920-row u32 cold archive while keeping the 3 newest u16 generations
        //      isolated.
        //   4. Exhaustively verify every series and multi-label intersections.
        let cache = Arc::new(LabelCache::new(64 << 20));
        let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
        const PHASE1_GEN_ROWS: u64 = 36_000;
        const PHASE2_GEN_ROWS: u64 = 16_384;
        const PHASE1_TOTAL: u64 = 7 * PHASE1_GEN_ROWS; // 252,000
        const FIRST_U32_ROWS: u64 = 4 * PHASE1_GEN_ROWS; // 144,000
        const SECOND_U32_AT: u64 = PHASE1_TOTAL + 5 * PHASE2_GEN_ROWS; // 333,920 (gen 12)
        const TOTAL_PAGED: u64 = PHASE1_TOTAL + 8 * PHASE2_GEN_ROWS; // 383,072 (gen 15)

        index.set_generation_rows(PHASE1_GEN_ROWS as usize);
        let scope = ScopeId(1);
        let insert_series = |n: u64| {
            let sid = id((n % 4) as u16, n / 4 + 1);
            let bucket = format!("b{}", n % 1024);
            let cohort = format!("c{}", n % 7);
            let stage = if n < FIRST_U32_ROWS {
                "u32_a"
            } else if n < PHASE1_TOTAL {
                "u32_b"
            } else {
                "u16_tail"
            };
            let row = labels(&[
                ("__name__", "wide_metric"),
                ("bucket", &bucket),
                ("cohort", &cohort),
                ("stage", stage),
            ]);
            index.insert(scope, sid, &row);
        };
        let publish_all = || {
            while let Some(plan) = index.page_plan() {
                assert!(plan.publish(page_writer()).unwrap());
                assert!(index.stats().paged_images <= MAX_LABEL_RUNS as u64);
            }
        };

        // Phase 1: 7 generations of 36,000 rows, plus row PHASE1_TOTAL to seal gen 7.
        for n in 0..=PHASE1_TOTAL {
            insert_series(n);
            if n > 0 && n % PHASE1_GEN_ROWS == 0 {
                publish_all();
            }
        }
        assert_eq!(
            index.paged_image_shapes(),
            vec![
                (FIRST_U32_ROWS as usize, 4),
                (PHASE1_GEN_ROWS as usize, 2),
                (PHASE1_GEN_ROWS as usize, 2),
                (PHASE1_GEN_ROWS as usize, 2),
            ],
            "7 x 36,000 rows must widen oldest 4 into a u32 archive while keeping 3 active runs isolated"
        );
        for probe in [0u64, 65_535, 65_536, FIRST_U32_ROWS - 1] {
            let expected_sid = id((probe % 4) as u16, probe / 4 + 1);
            let bucket = format!("b{}", probe % 1024);
            let cohort = format!("c{}", probe % 7);
            let got = index
                .candidates(
                    scope,
                    &[vec![
                        exact("__name__", "wide_metric"),
                        exact("bucket", &bucket),
                        exact("cohort", &cohort),
                        exact("stage", "u32_a"),
                    ]],
                )
                .unwrap();
            assert!(
                got.binary_search(&expected_sid).is_ok(),
                "missing series at first u32 page ordinal {probe}"
            );
        }

        // Phase 2: row `PHASE1_TOTAL` is already row 0 of generation 8.
        // Retune to 16,384 rows/gen and write 7 more generations (gens 8..=14) so two u32
        // cold archives coexist before gen 15 folds them together.
        index.tune_generation((PHASE2_GEN_ROWS as usize) * 256);
        for n in (PHASE1_TOTAL + 1)..TOTAL_PAGED {
            insert_series(n);
            if (n - PHASE1_TOTAL) % PHASE2_GEN_ROWS == 0 {
                publish_all();
                if n == SECOND_U32_AT {
                    assert_eq!(
                        index.paged_image_shapes(),
                        vec![
                            (216_000, 4),
                            (68_768, 4),
                            (PHASE2_GEN_ROWS as usize, 2),
                            (PHASE2_GEN_ROWS as usize, 2),
                            (PHASE2_GEN_ROWS as usize, 2),
                        ],
                        "expected two u32 cold pages alongside isolated recent u16 runs"
                    );
                }
            }
        }
        assert_eq!(
            index.paged_image_shapes(),
            vec![
                (216_000, 4),
                (68_768, 4),
                ((2 * PHASE2_GEN_ROWS) as usize, 2),
                (PHASE2_GEN_ROWS as usize, 2),
                (PHASE2_GEN_ROWS as usize, 2),
                (PHASE2_GEN_ROWS as usize, 2),
            ],
            "expected 2 u32 + 4 u16 runs right before the final cold re-merge"
        );

        // Seal gen 15 with a sentinel row to trigger the two-u32 cold archive re-merge.
        let sentinel = id(0, TOTAL_PAGED + 10);
        index.insert(
            scope,
            sentinel,
            &labels(&[
                ("__name__", "wide_metric"),
                ("bucket", "sentinel"),
                ("cohort", "c0"),
                ("stage", "sentinel"),
            ]),
        );
        publish_all();

        assert_eq!(
            index.paged_image_shapes(),
            vec![
                (SECOND_U32_AT as usize, 4),
                (PHASE2_GEN_ROWS as usize, 2),
                (PHASE2_GEN_ROWS as usize, 2),
                (PHASE2_GEN_ROWS as usize, 2),
            ],
            "final cold merge must fold both u32 archives + 2 u16 cold runs into one 333,920-row u32 archive while keeping 3 recent u16 runs isolated"
        );
        let st = index.stats();
        assert_eq!(st.paged_images, 4);
        assert_eq!(st.paged_series, TOTAL_PAGED);
        assert_eq!(st.series, TOTAL_PAGED + 1);
        assert_eq!(cache.measured_bytes(), st.heap_bytes as usize);

        // Exhaustively verify every single series (0..TOTAL_PAGED) across all 1,024 buckets.
        for b in 0..1024u64 {
            let bucket = format!("b{b}");
            let got = index
                .candidates(
                    scope,
                    &[vec![
                        exact("__name__", "wide_metric"),
                        exact("bucket", &bucket),
                    ]],
                )
                .unwrap();
            let mut expected: Vec<SeriesId> = (b..TOTAL_PAGED)
                .step_by(1024)
                .map(|n| id((n % 4) as u16, n / 4 + 1))
                .collect();
            expected.sort_unstable();
            assert_eq!(got, expected, "bucket mismatch for {bucket}");
        }

        // Verify multi-label exact intersections across u16/u32 and input-run boundaries.
        for probe in [
            0u64,
            65_535,
            65_536,
            FIRST_U32_ROWS - 1,
            FIRST_U32_ROWS,
            PHASE1_TOTAL - 1,
            PHASE1_TOTAL,
            SECOND_U32_AT - 1,
            SECOND_U32_AT,
            TOTAL_PAGED - 1,
        ] {
            let bucket_val = probe % 1024;
            let cohort_val = probe % 7;
            let (stage, range) = if probe < FIRST_U32_ROWS {
                ("u32_a", 0..FIRST_U32_ROWS)
            } else if probe < PHASE1_TOTAL {
                ("u32_b", FIRST_U32_ROWS..PHASE1_TOTAL)
            } else {
                ("u16_tail", PHASE1_TOTAL..TOTAL_PAGED)
            };
            let bucket = format!("b{bucket_val}");
            let cohort = format!("c{cohort_val}");
            let got = index
                .candidates(
                    scope,
                    &[vec![
                        exact("__name__", "wide_metric"),
                        exact("bucket", &bucket),
                        exact("cohort", &cohort),
                        exact("stage", stage),
                    ]],
                )
                .unwrap();
            let mut expected: Vec<SeriesId> = range
                .filter(|&n| n % 1024 == bucket_val && n % 7 == cohort_val)
                .map(|n| id((n % 4) as u16, n / 4 + 1))
                .collect();
            expected.sort_unstable();
            assert_eq!(
                got, expected,
                "multi-label intersection mismatch at probe {probe}"
            );
            let probe_sid = id((probe % 4) as u16, probe / 4 + 1);
            assert!(got.binary_search(&probe_sid).is_ok());
        }

        // Verify cross-stage multi-label intersection, SlotLocalBounds pruning, and sentinel lookup.
        let got_cross = index
            .candidates(
                scope,
                &[vec![
                    exact("__name__", "wide_metric"),
                    exact("bucket", "b42"),
                    exact("cohort", "c3"),
                ]],
            )
            .unwrap();
        let mut expected_cross: Vec<SeriesId> = (0..TOTAL_PAGED)
            .filter(|&n| n % 1024 == 42 && n % 7 == 3)
            .map(|n| id((n % 4) as u16, n / 4 + 1))
            .collect();
        expected_cross.sort_unstable();
        assert_eq!(got_cross, expected_cross);

        let mut bounds = crate::parts::SlotLocalBounds::new();
        let sid_for = |n: u64| id((n % 4) as u16, n / 4 + 1);
        let p_a = sid_for(65_536);
        let p_b = sid_for(SECOND_U32_AT);
        bounds.record(p_a);
        bounds.record(p_b);
        let bounded = index
            .candidates_if_bounds(
                scope,
                &[vec![
                    exact("__name__", "wide_metric"),
                    exact("bucket", "b0"),
                ]],
                Some(&bounds),
                |_| true,
            )
            .unwrap();
        assert!(bounded.binary_search(&p_a).is_ok());
        assert!(bounded.binary_search(&sid_for(0)).is_err());
        assert!(bounded.binary_search(&sid_for(TOTAL_PAGED - 1024)).is_err());
        assert!(bounded.iter().all(|&sid| bounds.may_contain(sid)));

        assert_eq!(
            index.candidates(
                scope,
                &[vec![
                    exact("__name__", "wide_metric"),
                    exact("bucket", "sentinel"),
                ]],
            ),
            Some(vec![sentinel])
        );
        assert_eq!(
            index.candidates(
                scope,
                &[vec![
                    exact("__name__", "wide_metric"),
                    exact("bucket", "b0"),
                    exact("stage", "nonexistent"),
                ]],
            ),
            Some(Vec::new())
        );

        drop(index);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }

    #[test]
    fn q5_phase1a_heap_generations_skip_disjoint_slot_local_bounds() {
        let cache = Arc::new(LabelCache::new(16 << 20));
        let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
        index.set_generation_rows(64);
        let scope = ScopeId(1);
        let mut all = Vec::new();
        // 5 retired sealed heap generations (waves 0..=4, 32 "hot" rows each) + 1 active
        // heap generation (wave 5, 10 "hot" rows). Do NOT publish paged images so all 6
        // generations remain on the heap.
        for wave in 0..6u64 {
            let hot_limit = if wave == 5 { 10 } else { 32 };
            for i in 0..64u64 {
                let slot = (i % 4) as u16;
                let local = wave * 16 + (i / 4) + 1;
                let sid = id(slot, local);
                let bucket = if i < hot_limit { "hot" } else { "cold" };
                let row = labels(&[
                    ("__name__", "heap_prune_metric"),
                    ("bucket", bucket),
                    ("wave", &format!("w{wave}")),
                ]);
                index.insert(scope, sid, &row);
                all.push((wave, i, sid));
            }
        }
        assert_eq!(index.stats().paged_images, 0);
        assert_eq!(index.stats().sealed_generations, 5);

        let mut active_bounds = crate::parts::SlotLocalBounds::new();
        let mut expected_active_hot = Vec::new();
        let mut expected_active_all = Vec::new();
        for &(w, i, sid) in &all {
            if w == 5 {
                active_bounds.record(sid);
                expected_active_all.push(sid);
                if i < 10 {
                    expected_active_hot.push(sid);
                }
            }
        }
        expected_active_hot.sort_unstable();
        expected_active_all.sort_unstable();

        // With heap-generation SlotLocalBounds pruning (A-Zero-2), the 5 disjoint retired
        // sealed generations (each holding 32 "hot" rows) are skipped before expansion,
        // so a tight admit cap of 10 succeeds instead of blowing up on retired matches.
        let got_hot = index
            .candidates_if_bounds(
                scope,
                &[vec![
                    exact("__name__", "heap_prune_metric"),
                    exact("bucket", "hot"),
                ]],
                Some(&active_bounds),
                |count| count <= 10,
            )
            .expect("disjoint sealed heap generations must be skipped before admit check");
        assert_eq!(got_hot, expected_active_hot);

        let got_metric = index
            .bounded_metric_candidates_for_bounds(
                scope,
                b"heap_prune_metric",
                64,
                Some(&active_bounds),
                || panic!("not demoted"),
            )
            .expect("bounded metric query with active bounds must succeed");
        assert_eq!(got_metric, expected_active_all);

        // Returning old series from wave 0 widens its slot bounds and MUST never be missed.
        let returning_sid = all[0].2;
        active_bounds.record(returning_sid);
        let got_with_returning = index
            .candidates_if_bounds(
                scope,
                &[vec![
                    exact("__name__", "heap_prune_metric"),
                    exact("bucket", "hot"),
                    exact("wave", "w0"),
                ]],
                Some(&active_bounds),
                |count| count <= 32,
            )
            .expect("returning old series must remain discoverable");
        assert!(got_with_returning.contains(&returning_sid));

        drop(index);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }

    #[test]
    fn q5_phase1a_plan_kept_runs_cold_left_merge_isolates_active_generation() {
        let cache = Arc::new(LabelCache::new(16 << 20));
        let index = Arc::new(LabelIndex::with_cache(Some(cache.clone())));
        const GEN_ROWS: u64 = 32;
        index.set_generation_rows(GEN_ROWS as usize);
        let scope = ScopeId(1);
        let mut all = Vec::new();

        let publish_all = |idx: &Arc<LabelIndex>| {
            while let Some(plan) = idx.page_plan() {
                assert!(plan.publish(page_writer()).unwrap());
                assert!(idx.stats().paged_images <= MAX_LABEL_RUNS as u64);
            }
        };

        // Insert 7 full waves + 1 sentinel row to cross the MAX_LABEL_RUNS = 6 merge boundary.
        for wave in 0..7u64 {
            for i in 0..GEN_ROWS {
                let slot = (i % 4) as u16;
                let local = wave * (GEN_ROWS / 4) + (i / 4) + 1;
                let sid = id(slot, local);
                let row = labels(&[
                    ("__name__", "left_merge_metric"),
                    ("pod", &format!("p-w{wave}-{}", i % 4)),
                    ("slot_group", &format!("g{}", i % 4)),
                ]);
                index.insert(scope, sid, &row);
                all.push((wave, i, sid));
            }
            publish_all(&index);
        }
        // Trigger rollover of wave 6 so wave 6 is published across the MAX_LABEL_RUNS boundary.
        let trigger_sid = id(0, 10_000);
        index.insert(
            scope,
            trigger_sid,
            &labels(&[
                ("__name__", "trigger_only"),
                ("pod", "trigger"),
                ("slot_group", "g0"),
            ]),
        );
        publish_all(&index);

        let shapes = index.paged_image_shapes();
        assert!(
            shapes.len() >= 2 && shapes.last().copied() == Some((GEN_ROWS as usize, 2)),
            "active wave 6 must stay isolated as its own {GEN_ROWS}-row image instead of merging with cold history; got shapes={shapes:?}"
        );

        let mut wave6_bounds = crate::parts::SlotLocalBounds::new();
        let mut expected_wave6 = Vec::new();
        for &(w, _, sid) in &all {
            if w == 6 {
                wave6_bounds.record(sid);
                expected_wave6.push(sid);
            }
        }
        expected_wave6.sort_unstable();

        let before = label_page_query_stats();
        let got_wave6 = index
            .bounded_metric_candidates_for_bounds(
                scope,
                b"left_merge_metric",
                128,
                Some(&wave6_bounds),
                || panic!("not demoted"),
            )
            .unwrap();
        let after = label_page_query_stats();
        assert_eq!(got_wave6, expected_wave6);
        let skipped = after.skipped_by_bounds - before.skipped_by_bounds;
        let probed = after.probes - before.probes;
        assert_eq!(
            probed, 1,
            "only the isolated wave 6 image should be probed; probed={probed}, skipped={skipped}, shapes={shapes:?}"
        );
        assert!(
            skipped >= 3,
            "older cold images must be skipped via disjoint SlotLocalBounds; probed={probed}, skipped={skipped}, shapes={shapes:?}"
        );

        // Continue up to 33 waves across repeated cold-cold merges and verify the newest
        // active wave remains isolated at every step, while wave 0 returning IDs stay visible.
        for wave in 7..33u64 {
            for i in 0..GEN_ROWS {
                let slot = (i % 4) as u16;
                let local = wave * (GEN_ROWS / 4) + (i / 4) + 1;
                let sid = id(slot, local);
                let row = labels(&[
                    ("__name__", "left_merge_metric"),
                    ("pod", &format!("p-w{wave}-{}", i % 4)),
                    ("slot_group", &format!("g{}", i % 4)),
                ]);
                index.insert(scope, sid, &row);
                all.push((wave, i, sid));
            }
            publish_all(&index);
        }
        let trigger2 = id(0, 20_000);
        index.insert(
            scope,
            trigger2,
            &labels(&[
                ("__name__", "trigger_only"),
                ("pod", "trigger2"),
                ("slot_group", "g0"),
            ]),
        );
        publish_all(&index);

        let shapes_33 = index.paged_image_shapes();
        assert!(
            shapes_33.len() <= MAX_LABEL_RUNS
                && shapes_33.last().copied() == Some((GEN_ROWS as usize, 2)),
            "after 33 waves newest generation must stay isolated; got {shapes_33:?}"
        );

        // Returning old series from wave 0 must still be found inside the cold archive.
        let returning_w0 = all[0].2;
        let mut mixed_bounds = crate::parts::SlotLocalBounds::new();
        for &(w, _, sid) in &all {
            if w == 32 {
                mixed_bounds.record(sid);
            }
        }
        mixed_bounds.record(returning_w0);
        let got_returning = index
            .candidates_if_bounds(
                scope,
                &[vec![
                    exact("__name__", "left_merge_metric"),
                    exact("pod", "p-w0-0"),
                ]],
                Some(&mixed_bounds),
                |_| true,
            )
            .unwrap();
        assert!(
            got_returning.contains(&returning_w0),
            "returning wave 0 series must never be lost after repeated cold-cold left merges"
        );

        drop(index);
        assert_eq!((cache.stats().eager_bytes, cache.measured_bytes()), (0, 0));
    }
}

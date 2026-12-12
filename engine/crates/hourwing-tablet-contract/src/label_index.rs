// SPDX-License-Identifier: Apache-2.0
//! Inverted label index of one tablet's [`ReplicaSeriesDirectory`](crate::ReplicaSeriesDirectory).
//!
//! The index maps `(scope, label name, label value)` to the series carrying that label. Series
//! are numbered in insertion order, so series created together, such as the series of one scrape
//! target, share compressed bitmap containers. A value carried by a single series costs its
//! bytes and about 14 more; a value's second series moves its postings into a Roaring bitmap.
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
use std::sync::{Arc, Mutex, RwLock, TryLockError};

/// Queued inserts beyond this count wait for the readers instead of growing the queue.
const MAX_QUEUED: usize = 1 << 16;
/// A posting holds one ordinal or, with this bit set, the position of its bitmap.
const MANY: u32 = 1 << 31;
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
    /// Distinct posting lists. Compacted values can share a list on a collision.
    pub postings: u64,
    /// `(series, label)` entries.
    pub entries: u64,
    /// Estimated heap footprint.
    pub heap_bytes: u64,
}

impl std::ops::AddAssign for LabelIndexStats {
    fn add_assign(&mut self, other: Self) {
        self.series += other.series;
        self.postings += other.postings;
        self.entries += other.entries;
        self.heap_bytes += other.heap_bytes;
    }
}

#[derive(Default)]
pub struct LabelIndex {
    state: RwLock<IndexState>,
    queued: Mutex<Vec<QueuedSeries>>,
    pub(crate) cache: Option<Arc<LabelCache>>,
}

struct IndexCharge {
    cache: Arc<LabelCache>,
    bytes: usize,
    /// Portion of the reservation backed by resident buffers.
    measured: usize,
}

impl IndexCharge {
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

#[derive(Default)]
struct IndexState {
    charge: Option<IndexCharge>,
    /// Insertion ordinal to series ID.
    series: Vec<SeriesId>,
    scopes: HashMap<ScopeId, ScopeIndex>,
    bitmaps: Vec<BitmapPosting>,
    /// Allocations inside scopes and bitmaps. Updated only for touched columns.
    nested_bytes: u64,
    /// A fresh distinct value can make an exact column eligible for compaction.
    may_compact: bool,
    hasher: foldhash::fast::RandomState,
    postings: u64,
    entries: u64,
    /// An ordinal or offset outgrew its `u32`. Lookups no longer restrict.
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

/// Ordinals arrive in increasing order. Only the last 16-bit Roaring
/// container can grow, so accounting never has to walk earlier containers.
#[derive(Default)]
struct BitmapPosting {
    bits: RoaringBitmap,
    containers: u16,
    last_key: u16,
    last_len: u16,
}

impl BitmapPosting {
    fn insert(&mut self, ordinal: u32) -> u64 {
        if !self.bits.insert(ordinal) {
            return 0;
        }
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
        bitmaps: &mut Vec<BitmapPosting>,
        nested_bytes: &mut u64,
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
            // RoaringBitmap::push scans a bitmap container for its maximum on every call.
            *nested_bytes += bitmaps[(*raw & !MANY) as usize].insert(ordinal);
        } else {
            let at = u32::try_from(bitmaps.len()).ok().filter(|&at| at < MANY)?;
            let mut bitmap = BitmapPosting::default();
            *nested_bytes += bitmap.insert(*raw);
            *nested_bytes += bitmap.insert(ordinal);
            bitmaps.push(bitmap);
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
        // buffer before reserving the new table. Bitmap ordinals stay valid.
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
    Many(&'a RoaringBitmap),
}

impl Posting<'_> {
    fn len(self) -> u64 {
        match self {
            Self::One(_) => 1,
            Self::Many(bitmap) => bitmap.len(),
        }
    }

    fn add_to(self, out: &mut RoaringBitmap) {
        match self {
            Self::One(ordinal) => {
                out.insert(ordinal);
            }
            Self::Many(bitmap) => *out |= bitmap,
        }
    }

    fn remove_from(self, out: &mut RoaringBitmap) {
        match self {
            Self::One(ordinal) => {
                out.remove(ordinal);
            }
            Self::Many(bitmap) => *out -= bitmap,
        }
    }
}

impl IndexState {
    fn heap_bytes(&self) -> usize {
        self.series.capacity() * size_of::<SeriesId>()
            + self.bitmaps.capacity() * size_of::<BitmapPosting>()
            + self.scopes.allocation_size()
            + self.nested_bytes as usize
    }

    /// A new tenant owns several minimum-sized allocations even for one
    /// short label. Admit these up front, then settle against actual capacities.
    fn first_row_cost(&self, labels: &[CanonicalLabel]) -> usize {
        // Vec starts at four entries. Allow up to two hash buckets per
        // name slot and a trailing group of control bytes (hashbrown 0.15).
        let slots = labels.len().next_power_of_two().max(4);
        let per_slot = size_of::<(Box<[u8]>, LabelValues)>()
            + size_of::<(u32, u32)>()
            + 2 * (size_of::<u32>() + 1);
        let mut cost = slots.saturating_mul(per_slot).saturating_add(16);
        if self.scopes.len() == self.scopes.capacity() {
            // The first four buckets, or the increase when doubling.
            let initial = 4 * (size_of::<(ScopeId, ScopeIndex)>() + 1) + 16;
            cost = cost.saturating_add(self.scopes.allocation_size().max(initial));
        }
        if self.series.len() == self.series.capacity() {
            cost = cost.saturating_add(self.series.capacity().max(4) * size_of::<SeriesId>());
        }
        // Each exact dictionary starts with two u32 vectors, four hash
        // buckets and a byte vector with a minimum capacity of eight.
        let dictionary = 2 * 4 * size_of::<u32>() + 4 * (size_of::<u32>() + 1) + 16;
        labels.iter().fold(cost, |total, label| {
            total.saturating_add(dictionary + label.name.len() + label.value.len().max(8))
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

    /// A scope's first row or a capacity jump can cost more than the payload.
    /// Settle it under the write lock even if this is the tablet's last insert.
    fn settle(&mut self, first_row: bool) -> bool {
        let measured = self.heap_bytes();
        let Some(charge) = &mut self.charge else {
            return true;
        };
        let reserved = if first_row {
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
        let first_row = self.charge.is_some() && !self.scopes.contains_key(&scope);
        if self.charge.is_some() {
            let cost = if first_row {
                self.first_row_cost(labels)
            } else {
                labels.iter().fold(64usize, |total, label| {
                    total.saturating_add(64 + label.name.len() + label.value.len())
                })
            };
            if self.reserve(cost).is_none() {
                self.demote();
                return false;
            }
        }
        self.insert(scope, series, pairs(labels));
        if self.overflowed || !self.settle(first_row) {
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
        let Self {
            scopes,
            bitmaps,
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
                bitmaps,
                nested_bytes,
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
        *nested_bytes += index.buffer_bytes() - before;
    }

    fn posting(&self, raw: u32) -> Posting<'_> {
        if raw & MANY == 0 {
            Posting::One(raw)
        } else {
            Posting::Many(&self.bitmaps[(raw & !MANY) as usize].bits)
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
        }
    }
}

impl LabelIndex {
    pub(crate) fn with_cache(cache: Option<Arc<LabelCache>>) -> Self {
        let charge = cache.clone().map(|cache| IndexCharge {
            cache,
            bytes: 0,
            measured: 0,
        });
        Self {
            state: RwLock::new(IndexState {
                charge,
                ..IndexState::default()
            }),
            queued: Mutex::default(),
            cache,
        }
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// Indexes a series. Inserting the same series again only adds a duplicate candidate.
    pub fn insert(&self, scope: ScopeId, series: SeriesId, labels: &[CanonicalLabel]) {
        let mut state = match self.state.try_write() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => {
                let Ok(mut queued) = self.queued.lock() else {
                    return;
                };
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
        state.insert_series(scope, series, labels);
    }

    /// Returns the ascending, deduplicated candidates in `scope` for the disjunction of
    /// `clauses`, or `None` when any clause cannot be safely restricted.
    pub fn candidates(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
    ) -> Option<Vec<SeriesId>> {
        if clauses
            .iter()
            .any(|terms| !terms.iter().any(LabelTerm::restricts))
        {
            return None;
        }
        let state = self.state.read().ok().filter(|state| !state.overflowed)?;
        let mut ordinals = RoaringBitmap::new();
        if let Some(index) = state.scopes.get(&scope) {
            for terms in clauses {
                // Dropping an unrestricted branch would narrow the disjunction.
                ordinals |= state.clause(index, terms)?;
            }
        }
        let mut out: Vec<SeriesId> = ordinals
            .iter()
            .filter_map(|ordinal| state.series.get(ordinal as usize).copied())
            .collect();
        // Hold the read lock so no insert can fold the queue between the two reads.
        let queued = self.queued.lock().ok()?;
        out.extend(
            queued
                .iter()
                .filter(|entry| entry.scope == scope)
                .map(|entry| entry.series),
        );
        drop(queued);
        drop(state);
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
        let series = self.state.read().map_or(0, |s| s.series.len());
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
        index.insert(ScopeId(1), id(1, 3), &labels(&[("__name__", "up")]));
        assert!(index.queued.lock().expect("queue").is_empty());
        assert_eq!(
            index.candidates(ScopeId(1), &up()),
            Some(vec![first, id(1, 3)])
        );
    }

    #[test]
    fn one_row_scopes_cannot_leave_unbilled_buffers_between_checks() {
        let budget = 96 << 10;
        let cache = Arc::new(LabelCache::new(budget));
        let index = LabelIndex::with_cache(Some(cache.clone()));
        let row = labels(&[("__name__", "m")]);
        for n in 1..=512 {
            let before = cache.measured_bytes();
            let allowance = index.state.read().unwrap().first_row_cost(&row);
            index.insert(ScopeId(n), id(1, u64::from(n)), &row);
            let state = index.state.read().unwrap();
            if n <= 32 {
                assert_eq!(state.scopes.len(), n as usize);
            }
            // Independent census of the allocations in this singleton workload.
            assert!(state.bitmaps.is_empty());
            let mut bytes =
                state.series.capacity() * size_of::<SeriesId>() + state.scopes.allocation_size();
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
        index.insert(scope, id(1, 1), &row);
        // Leave room for the payload estimate, but not the first bitmap.
        let other = budget * 3 / 4 - cache.stats().eager_bytes - 160;
        assert!(cache.resize(0, other));
        index.insert(scope, id(1, 2), &row);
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
    fn bitmap_accounting_stops_at_bitset_size_and_tracks_new_containers() {
        let mut posting = BitmapPosting::default();
        let bytes: u64 = (0..4096).map(|n| posting.insert(n)).sum();
        assert!(bytes >= 8192);
        assert_eq!(posting.insert(4096), 0);
        assert_eq!(posting.insert(4096), 0);
        let next = posting.insert(1 << 16);
        assert!(next > 0);
        for group in 2..=3 {
            assert_eq!(posting.insert(group << 16), next);
        }
        assert!(posting.insert(4 << 16) > next);
        assert_eq!(posting.bits.len(), 4101);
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
        assert_eq!((stats.series, stats.postings), (series, series + 2));
        // 12 value bytes, 8 for the series, and about 14 for the posting and its hash slot.
        let per_series = stats.heap_bytes / series;
        assert!(per_series < 64, "{per_series} heap bytes per series");
        assert_eq!(
            index.candidates(ScopeId(1), &[vec![exact("pod", "api-00012345")]]),
            Some(vec![id((12_345 % 128) as u16, 1 + 12_345 / 128)])
        );
    }

    // The 512-row heap exceeds the 24 KiB early compaction threshold.
    const CONSTRAINED: usize = 96 << 10;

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
        let state = index.state.read().unwrap();
        matches!(
            state.scopes[&scope].values(&state.hasher, name),
            Some(LabelValues::Compact(_))
        )
    }

    #[test]
    fn shared_pressure_counts_resident_buffers_and_ignores_pending_charges() {
        let budget = 192 << 10;
        let index = tasks(Some(budget));
        let cache = index.cache.clone().unwrap();
        let heap = index.stats().heap_bytes as usize;
        let reserved = cache.stats().eager_bytes;
        assert!(heap < budget / 4 && reserved > budget / 4);

        // Counting the other tablet's reservation would cause a false alarm.
        let other = LabelIndex::with_cache(Some(cache.clone()));
        for n in 1..=120 {
            other.insert(ScopeId(2), id(2, n), &task(n));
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
        for n in 121..=512 {
            other.insert(ScopeId(2), id(2, n), &task(n));
        }
        assert!(2 * heap >= budget / 4);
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
            index.state.write().unwrap().reserve(cost).unwrap();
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
    fn pressure_compacts_only_the_high_cardinality_dictionary() {
        for budget in [None, Some(4 << 20), Some(CONSTRAINED)] {
            let index = tasks(budget);
            let scope = ScopeId(1);
            let before = index.stats().heap_bytes;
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
                let state = index.state.read().unwrap();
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
        // Preserve both postings, then promote one to a bitmap on another insert.
        let value = "task-0000000000000001";
        {
            let mut state = index.state.write().unwrap();
            let IndexState { scopes, hasher, .. } = &mut *state;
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
        let found = read();
        for n in [1, 2, 514] {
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

        // Another tablet claims the rest of the eager budget. The series
        // vector just grew at row 1025, so reconciling cannot free enough.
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
        ) {
            let index = LabelIndex::new();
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
}

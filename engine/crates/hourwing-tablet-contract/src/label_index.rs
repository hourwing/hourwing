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
    /// Distinct `(scope, name, value)` entries.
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
}

impl IndexCharge {
    fn queued(cache: &Arc<LabelCache>, labels: &[CanonicalLabel]) -> Option<Self> {
        let bytes = labels
            .iter()
            .fold(2 * size_of::<QueuedSeries>(), |sum, label| {
                sum.saturating_add(
                    size_of::<CanonicalLabel>() + label.name.len() + label.value.len(),
                )
            });
        cache.resize(0, bytes).then(|| Self {
            cache: cache.clone(),
            bytes,
        })
    }
}

impl Drop for IndexCharge {
    fn drop(&mut self) {
        self.cache.resize(self.bytes, 0);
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
    bitmaps: Vec<RoaringBitmap>,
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

/// Distinct values of one label name, numbered in first-seen order.
#[derive(Default)]
struct LabelValues {
    bytes: Vec<u8>,
    /// End offset of each value in `bytes`.
    ends: Vec<u32>,
    postings: Vec<u32>,
    by_hash: HashTable<u32>,
}

fn value_at<'a>(bytes: &'a [u8], ends: &[u32], id: u32) -> &'a [u8] {
    let id = id as usize;
    let start = if id == 0 { 0 } else { ends[id - 1] as usize };
    &bytes[start..ends[id] as usize]
}

impl LabelValues {
    fn value(&self, id: u32) -> &[u8] {
        value_at(&self.bytes, &self.ends, id)
    }

    fn find(&self, hasher: &impl BuildHasher, value: &[u8]) -> Option<u32> {
        self.by_hash
            .find(hasher.hash_one(value), |&id| {
                value_at(&self.bytes, &self.ends, id) == value
            })
            .copied()
    }

    fn len(&self) -> u64 {
        self.postings.len() as u64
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

fn table_bytes(capacity: usize, entry: usize) -> u64 {
    (capacity * 8 / 7 * (entry + 1)) as u64
}

impl IndexState {
    /// Reconcile the estimated heap every 512 new series. Between samples, charge
    /// label payloads and admission overhead, including for catalogs being replayed.
    fn admit(&mut self, labels: &[CanonicalLabel]) -> bool {
        if self.overflowed {
            return false;
        }
        let Some(charge) = &self.charge else {
            return true;
        };
        let cost = labels.iter().fold(64usize, |total, label| {
            total.saturating_add(64 + label.name.len() + label.value.len())
        });
        let sampled = self.series.len() % 512 == 0;
        let bytes = if sampled {
            self.stats().heap_bytes as usize
        } else {
            charge.bytes
        };
        let mut next = bytes.saturating_add(cost);
        if !charge.cache.resize(charge.bytes, next) {
            // At the boundary, use the real capacities once before giving up the table.
            next = (self.stats().heap_bytes as usize).saturating_add(cost);
            if !charge.cache.resize(charge.bytes, next) {
                charge.cache.demote();
                *self = Self {
                    overflowed: true,
                    ..Self::default()
                };
                return false;
            }
        }
        if let Some(charge) = &mut self.charge {
            charge.bytes = next;
        }
        true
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
            hasher,
            postings,
            entries,
            overflowed,
            ..
        } = self;
        let index = scopes.entry(scope).or_default();
        let mut position = 0;
        for (name, value) in labels {
            let cached = index.last.get(position).copied().filter(|&(n, v)| {
                let (cached_name, values) = &index.names[n as usize];
                **cached_name == *name && values.value(v) == value
            });
            let (n, v) = match cached {
                Some(hit) => hit,
                None => {
                    let n = match index.find_name(hasher, name) {
                        Some(n) => n,
                        None => {
                            let Ok(n) = u32::try_from(index.names.len()) else {
                                *overflowed = true;
                                return;
                            };
                            index.names.push((name.into(), LabelValues::default()));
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
                    let hash = hasher.hash_one(value);
                    match values.by_hash.find(hash, |&id| {
                        value_at(&values.bytes, &values.ends, id) == value
                    }) {
                        Some(&v) => (n, v),
                        None => {
                            let Some(end) = values
                                .bytes
                                .len()
                                .checked_add(value.len())
                                .and_then(|end| u32::try_from(end).ok())
                            else {
                                *overflowed = true;
                                return;
                            };
                            values.bytes.extend_from_slice(value);
                            values.ends.push(end);
                            let v = values.postings.len() as u32;
                            // The new value's posting is this series alone.
                            values.postings.push(ordinal);
                            let LabelValues {
                                bytes,
                                ends,
                                by_hash,
                                ..
                            } = values;
                            by_hash.insert_unique(hash, v, |&id| {
                                hasher.hash_one(value_at(bytes, ends, id))
                            });
                            *postings += 1;
                            *entries += 1;
                            remember(&mut index.last, position, (n, v));
                            position += 1;
                            continue;
                        }
                    }
                }
            };
            let raw = &mut index.names[n as usize].1.postings[v as usize];
            if *raw & MANY != 0 {
                // `RoaringBitmap::push` scans a bitmap container for its maximum on every call.
                bitmaps[(*raw & !MANY) as usize].insert(ordinal);
            } else {
                let Some(at) = u32::try_from(bitmaps.len()).ok().filter(|&at| at < MANY) else {
                    *overflowed = true;
                    return;
                };
                let mut bitmap = RoaringBitmap::new();
                bitmap.insert(*raw);
                bitmap.insert(ordinal);
                bitmaps.push(bitmap);
                *raw = MANY | at;
            }
            *entries += 1;
            remember(&mut index.last, position, (n, v));
            position += 1;
        }
        index.last.truncate(position);
    }

    fn posting(&self, raw: u32) -> Posting<'_> {
        if raw & MANY == 0 {
            Posting::One(raw)
        } else {
            Posting::Many(&self.bitmaps[(raw & !MANY) as usize])
        }
    }

    fn find(&self, values: &LabelValues, value: &[u8]) -> Option<Posting<'_>> {
        let id = values.find(&self.hasher, value)?;
        Some(self.posting(values.postings[id as usize]))
    }

    fn require(
        &self,
        index: &ScopeIndex,
        name: &[u8],
        selector: &ValueSelector<'_>,
    ) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        let Some(values) = index.values(&self.hasher, name) else {
            return out;
        };
        match selector {
            ValueSelector::Exact(value) => {
                if let Some(posting) = self.find(values, value) {
                    posting.add_to(&mut out);
                }
            }
            ValueSelector::AnyOf(candidates) => {
                for value in candidates.iter() {
                    if let Some(posting) = self.find(values, value) {
                        posting.add_to(&mut out);
                    }
                }
            }
            ValueSelector::Matching(predicate) => {
                for (id, &raw) in values.postings.iter().enumerate() {
                    if predicate.accepts(value_at(&values.bytes, &values.ends, id as u32)) {
                        self.posting(raw).add_to(&mut out);
                    }
                }
            }
        }
        out
    }

    /// The number of series a term selects, or `None` when only evaluating it can tell.
    fn estimate(
        &self,
        index: &ScopeIndex,
        name: &[u8],
        selector: &ValueSelector<'_>,
    ) -> Option<u64> {
        let Some(values) = index.values(&self.hasher, name) else {
            return Some(0);
        };
        let count = |value: &[u8]| self.find(values, value).map_or(0, Posting::len);
        match selector {
            ValueSelector::Exact(value) => Some(count(value)),
            ValueSelector::AnyOf(candidates) => Some(candidates.iter().map(|v| count(v)).sum()),
            ValueSelector::Matching(_) => None,
        }
    }

    /// Candidate ordinals of one conjunction, or `None` when it has no `Require` term.
    fn clause(&self, index: &ScopeIndex, terms: &[LabelTerm<'_>]) -> Option<RoaringBitmap> {
        let mut sized = Vec::new();
        let mut predicates = Vec::new();
        for term in terms {
            if let LabelTerm::Require { name, values } = term {
                match self.estimate(index, name, values) {
                    Some(size) => sized.push((size, *name, values)),
                    None => predicates.push((*name, values)),
                }
            }
        }
        sized.sort_unstable_by_key(|&(size, ..)| size);
        let mut acc: Option<RoaringBitmap> = None;
        for (_, name, values) in sized {
            let found = self.require(index, name, values);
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
        for (name, values) in predicates {
            let distinct = index.values(&self.hasher, name).map_or(0, LabelValues::len);
            // Testing every value costs more than checking a few candidates' labels.
            if acc
                .as_ref()
                .is_some_and(|acc| acc.len() < PREDICATE_FLOOR.max(distinct / 16))
            {
                continue;
            }
            let found = self.require(index, name, values);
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
                let posting = index
                    .values(&self.hasher, name)
                    .and_then(|values| self.find(values, value));
                if let Some(posting) = posting {
                    posting.remove_from(&mut acc);
                }
            }
        }
        Some(acc)
    }

    fn stats(&self) -> LabelIndexStats {
        let mut heap = (self.series.capacity() * size_of::<SeriesId>()
            + self.bitmaps.capacity() * size_of::<RoaringBitmap>()) as u64
            + table_bytes(self.scopes.capacity(), size_of::<(ScopeId, ScopeIndex)>());
        for bitmap in &self.bitmaps {
            let stats = bitmap.statistics();
            heap += u64::from(stats.n_containers) * 32
                + stats.n_bytes_array_containers
                + stats.n_bytes_bitset_containers;
        }
        for index in self.scopes.values() {
            heap += (index.names.capacity() * size_of::<(Box<[u8]>, LabelValues)>()
                + index.last.capacity() * size_of::<(u32, u32)>()) as u64
                + table_bytes(index.by_name.capacity(), size_of::<u32>());
            for (name, values) in &index.names {
                heap += (name.len()
                    + values.bytes.capacity()
                    + (values.ends.capacity() + values.postings.capacity()) * size_of::<u32>())
                    as u64
                    + table_bytes(values.by_hash.capacity(), size_of::<u32>());
            }
        }
        LabelIndexStats {
            series: self.series.len() as u64,
            postings: self.postings,
            entries: self.entries,
            heap_bytes: heap,
        }
    }
}

impl LabelIndex {
    pub(crate) fn with_cache(cache: Option<Arc<LabelCache>>) -> Self {
        let charge = cache.clone().map(|cache| IndexCharge { cache, bytes: 0 });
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
                let charge = self
                    .cache
                    .as_ref()
                    .and_then(|cache| IndexCharge::queued(cache, labels));
                if queued.len() < MAX_QUEUED && (self.cache.is_none() || charge.is_some()) {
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
                if !state.admit(&entry.labels) {
                    break;
                }
                state.insert(entry.scope, entry.series, pairs(&entry.labels));
            }
        }
        if !state.admit(labels) {
            return;
        }
        state.insert(scope, series, pairs(labels));
    }

    /// Returns the ascending, deduplicated candidates in `scope` for the disjunction of
    /// `clauses`, or `None` when a clause has no `Require` term and so cannot be restricted.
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
                if let Some(found) = state.clause(index, terms) {
                    ordinals |= found;
                }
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

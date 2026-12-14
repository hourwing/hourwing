// SPDX-License-Identifier: Apache-2.0
//! A shared pool budget for the incremental label indexes and the hot postings of
//! directories that outgrow them. A cold miss is never evidence that a series is absent.

use crate::ids::{ScopeId, SeriesId, TabletId};
use crate::label_index::{LabelTerm, ValueSelector};
use crate::series::CanonicalLabel;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

#[derive(Debug)]
pub struct LabelCache {
    budget: usize,
    /// Admission includes conservative payload reservations.
    eager_bytes: AtomicUsize,
    /// Resident index buffers plus queued writes, shared across tablets.
    measured_bytes: AtomicUsize,
    next_version: AtomicU64,
    demotions: AtomicU64,
    scans: AtomicU64,
    // Shared across tablets. Never evict bits while a directory can refer
    // to this cache. A full filter simply falls back to exact lookup.
    metric_words: Box<[AtomicU64]>,
    filter_hasher: RandomState,
    metric_rejects: AtomicU64,
    label_words: Box<[AtomicU64]>,
    label_rejects: AtomicU64,
    inspected_definitions: AtomicU64,
    hot: Mutex<HotPostings>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct LabelCacheStats {
    pub budget: usize,
    pub eager_bytes: usize,
    pub hot_bytes: usize,
    pub metric_filter_bytes: usize,
    pub metric_rejects: u64,
    pub label_filter_bytes: usize,
    pub label_rejects: u64,
    pub inspected_definitions: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub demotions: u64,
    pub scans: u64,
}

/// A version owns keys in the bounded LRU. It never owns the postings themselves.
#[derive(Debug)]
pub(crate) struct PostingVersion {
    id: u64,
    cache: Weak<LabelCache>,
}

type Version = Arc<OnceLock<PostingVersion>>;

/// A new ID forks the directory version. Keep only two recent exact keys'
/// versions across unrelated additions. Each branch invalidates its own hints.
/// Even when the hash collides, the LRU compares the full scope, name and value.
#[derive(Debug, Default)]
pub(crate) struct PostingVersions {
    pub(crate) current: Version,
    recent: Mutex<[Option<(u64, Version)>; 2]>,
}

impl Clone for PostingVersions {
    fn clone(&self) -> Self {
        // A writer never waits for a query. Losing a hint just costs a miss.
        let recent = self
            .recent
            .try_lock()
            .map(|r| r.clone())
            .unwrap_or_default();
        Self {
            current: Arc::clone(&self.current),
            recent: Mutex::new(recent),
        }
    }
}

impl PostingVersions {
    pub(crate) fn advance(&mut self) {
        if let Some(version) = Arc::get_mut(&mut self.current) {
            version.take();
        } else {
            self.current = Arc::default();
        }
    }

    fn invalidate(&mut self, hash: u64) {
        if let Ok([newest, older]) = self.recent.get_mut() {
            if matches!(newest, Some((tag, _)) if *tag == hash) {
                *newest = older.take();
            } else if matches!(older, Some((tag, _)) if *tag == hash) {
                *older = None;
            }
        }
    }

    fn previous(&self, hash: u64) -> Option<Version> {
        let mut recent = self.recent.lock().ok()?;
        if matches!(&recent[1], Some((tag, _)) if *tag == hash) {
            recent.swap(0, 1);
        }
        let (tag, version) = recent[0].as_ref()?;
        (*tag == hash).then(|| Arc::clone(version))
    }

    fn remember(&self, hash: u64, version: &Version) {
        if let Ok(mut recent) = self.recent.lock() {
            if matches!(&recent[0], Some((tag, _)) if *tag == hash) {
                return;
            }
            recent[1] = recent[0].take();
            recent[0] = Some((hash, Arc::clone(version)));
        }
    }
}

impl Drop for PostingVersion {
    fn drop(&mut self) {
        let Some(cache) = self.cache.upgrade() else {
            return;
        };
        // Never wait for a reader or sweep an entire cache on the write path.
        // Contended and oversized retirements are covered by the normal LRU.
        if let Ok(mut hot) = cache.hot.try_lock() {
            hot.retire(self.id);
        };
    }
}

#[derive(Debug, Default)]
struct HotPostings {
    entries: BTreeMap<Arc<Key>, (u64, Arc<[SeriesId]>)>,
    order: BTreeMap<u64, Arc<Key>>,
    tick: u64,
    bytes: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    version: u64,
    scope: ScopeId,
    name: Box<[u8]>,
    value: Box<[u8]>,
}

impl Key {
    fn charge(&self, ids: &[SeriesId]) -> usize {
        // Both trees, their nodes, shared pointers and the owned key and posting.
        256 + self.name.len() + self.value.len() + std::mem::size_of_val(ids)
    }
}

impl HotPostings {
    fn retire(&mut self, version: u64) {
        const RETIRE_LIMIT: usize = 16;
        let floor = Key {
            version,
            scope: ScopeId(0),
            name: Box::default(),
            value: Box::default(),
        };
        for _ in 0..RETIRE_LIMIT {
            let Some((key, _)) = self.entries.range::<Key, _>(&floor..).next() else {
                break;
            };
            if key.version != version {
                break;
            }
            let key = key.clone();
            if let Some((tick, ids)) = self.entries.remove(&key) {
                self.order.remove(&tick);
                self.bytes -= key.charge(&ids);
                self.evictions += 1;
            }
        }
    }

    fn get(&mut self, key: &Key) -> Option<&Arc<[SeriesId]>> {
        let Some((tick, ids)) = self.entries.get_mut(key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        let owned = self.order.remove(tick)?;
        self.tick += 1;
        *tick = self.tick;
        self.order.insert(*tick, owned);
        Some(ids)
    }

    fn put(&mut self, key: Key, ids: Arc<[SeriesId]>, budget: usize) {
        let charge = key.charge(&ids);
        if charge > budget || self.entries.contains_key(&key) {
            return;
        }
        while self.bytes > budget - charge {
            let Some((_, oldest)) = self.order.pop_first() else {
                return;
            };
            if let Some((_, expired)) = self.entries.remove(&oldest) {
                self.bytes -= oldest.charge(&expired);
                self.evictions += 1;
            }
        }
        let key = Arc::new(key);
        self.tick += 1;
        self.bytes += charge;
        self.order.insert(self.tick, key.clone());
        self.entries.insert(key, (self.tick, ids));
    }
}

// A disjunction needs negative evidence for every branch. An empty
// value might also match an absent label and cannot disprove a match.
fn rejects_all(clauses: &[Vec<LabelTerm<'_>>], missing: impl Fn(&[u8], &[u8]) -> bool) -> bool {
    !clauses.is_empty()
        && clauses.iter().all(|terms| {
            terms.iter().any(|term| {
                let LabelTerm::Require { name, values } = term else {
                    return false;
                };
                let absent = |value: &[u8]| !value.is_empty() && missing(name, value);
                match values {
                    ValueSelector::Exact(value) => absent(value),
                    ValueSelector::AnyOf(choices) => {
                        !choices.is_empty() && choices.iter().all(|value| absent(value))
                    }
                    ValueSelector::Matching(_) => false,
                }
            })
        })
}

impl LabelCache {
    pub fn new(budget: usize) -> Self {
        // Share one fixed allocation across all scopes and tablets. Tiny caches
        // keep their posting space instead of filling a small filter immediately.
        let label_bytes = if budget >= 1 << 20 {
            (budget / 32).min(8 << 20)
        } else {
            0
        };
        Self {
            budget,
            eager_bytes: AtomicUsize::new(0),
            measured_bytes: AtomicUsize::new(0),
            next_version: AtomicU64::new(1),
            demotions: AtomicU64::new(0),
            scans: AtomicU64::new(0),
            metric_words: (0..(budget / 256).min(64 << 10) / size_of::<AtomicU64>())
                .map(|_| AtomicU64::new(0))
                .collect(),
            filter_hasher: RandomState::new(),
            metric_rejects: AtomicU64::new(0),
            label_words: (0..label_bytes / size_of::<AtomicU64>())
                .map(|_| AtomicU64::new(0))
                .collect(),
            label_rejects: AtomicU64::new(0),
            inspected_definitions: AtomicU64::new(0),
            hot: Mutex::default(),
        }
    }

    pub fn stats(&self) -> LabelCacheStats {
        let hot = self.hot.lock().unwrap_or_else(|err| err.into_inner());
        LabelCacheStats {
            budget: self.budget,
            eager_bytes: self.eager_bytes.load(Ordering::Relaxed),
            hot_bytes: hot.bytes,
            metric_filter_bytes: std::mem::size_of_val(&*self.metric_words),
            metric_rejects: self.metric_rejects.load(Ordering::Relaxed),
            label_filter_bytes: std::mem::size_of_val(&*self.label_words),
            label_rejects: self.label_rejects.load(Ordering::Relaxed),
            inspected_definitions: self.inspected_definitions.load(Ordering::Relaxed),
            hits: hot.hits,
            misses: hot.misses,
            evictions: hot.evictions,
            demotions: self.demotions.load(Ordering::Relaxed),
            scans: self.scans.load(Ordering::Relaxed),
        }
    }

    /// Count each slot visited while filling a cold posting, including fills
    /// stopped by the size limit. Hot hits never start a fill.
    pub(crate) fn record_inspected(&self, count: u64) {
        self.inspected_definitions
            .fetch_add(count, Ordering::Relaxed);
    }

    /// Pending payload reservations alone must not trigger compaction.
    pub(crate) fn under_pressure(&self) -> bool {
        self.measured_bytes() >= self.budget / 4
    }

    pub(crate) fn measured_bytes(&self) -> usize {
        self.measured_bytes.load(Ordering::Relaxed)
    }

    /// Queued writes already own their payloads and count towards both totals.
    pub(crate) fn resize(&self, old: usize, new: usize) -> bool {
        self.resize_index(old, new, old, new)
    }

    pub(crate) fn resize_index(
        &self,
        old: usize,
        new: usize,
        previous_heap: usize,
        heap: usize,
    ) -> bool {
        debug_assert!(previous_heap <= old && heap <= new);
        let limit = self.budget - self.budget / 4;
        if old != new
            && self
                .eager_bytes
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_sub(old)?
                        .checked_add(new)
                        .filter(|&next| next <= limit)
                })
                .is_err()
        {
            return false;
        }
        // Capacity changes covered by an existing reservation need no
        // second update of the shared admission counter.
        if heap > previous_heap {
            self.measured_bytes
                .fetch_add(heap - previous_heap, Ordering::Relaxed);
        } else if heap < previous_heap {
            self.measured_bytes
                .fetch_sub(previous_heap - heap, Ordering::Relaxed);
        }
        true
    }

    pub(crate) fn demote(&self) {
        self.demotions.fetch_add(1, Ordering::Relaxed);
    }

    fn filter_word(words: &[AtomicU64], hash: u64) -> (&AtomicU64, u64) {
        let index = (hash >> 32) as usize % words.len();
        let mask = 1u64 << (hash & 63) | 1u64 << ((hash >> 6) & 63) | 1u64 << ((hash >> 12) & 63);
        (&words[index], mask)
    }

    fn metric_word(&self, scope: ScopeId, value: &[u8]) -> (&AtomicU64, u64) {
        Self::filter_word(
            &self.metric_words,
            self.filter_hasher.hash_one((scope, value)),
        )
    }

    // Query and publication must use the same eligibility rule and full hash.
    fn label_hash(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        name: &[u8],
        value: &[u8],
    ) -> Option<u64> {
        (!self.label_words.is_empty() && name != b"__name__" && !value.is_empty())
            .then(|| self.filter_hasher.hash_one((tablet, scope, name, value)))
    }

    // All directory branches record before publication. Never clear a bit
    // when a branch is discarded, a tablet moves or an eager index retires.
    pub(crate) fn record_labels(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        labels: &[CanonicalLabel],
        versions: &mut PostingVersions,
    ) {
        self.record_metric(scope, labels);
        if self.label_words.is_empty() {
            return;
        }
        for label in labels {
            let Some(hash) =
                self.label_hash(tablet, scope, label.name.as_bytes(), label.value.as_bytes())
            else {
                continue;
            };
            // Repeated values (including aliases) normally set no new filter bits.
            versions.invalidate(hash);
            let (word, bits) = Self::filter_word(&self.label_words, hash);
            if word.load(Ordering::Relaxed) & bits != bits {
                word.fetch_or(bits, Ordering::Relaxed);
            }
        }
    }

    /// A missing bit rules out one required, nonempty label on this tablet.
    /// Collisions and unknown predicates always defer to the exact read.
    pub(crate) fn rejects_labels(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
    ) -> bool {
        if self.label_words.is_empty() {
            return false;
        }
        let rejected = rejects_all(clauses, |name, value| {
            let Some(hash) = self.label_hash(tablet, scope, name, value) else {
                return false;
            };
            let (word, bits) = Self::filter_word(&self.label_words, hash);
            word.load(Ordering::Relaxed) & bits != bits
        });
        if rejected {
            self.label_rejects.fetch_add(1, Ordering::Relaxed);
        }
        rejected
    }

    /// Record before a new definition can be published, including after an
    /// index demotion. Bits set by an aborted branch only cause extra probes.
    fn record_metric(&self, scope: ScopeId, labels: &[CanonicalLabel]) {
        if self.metric_words.is_empty() {
            return;
        }
        let Some(metric) = labels.iter().find(|label| label.name == "__name__") else {
            return;
        };
        let (word, bits) = self.metric_word(scope, metric.value.as_bytes());
        if word.load(Ordering::Relaxed) & bits != bits {
            word.fetch_or(bits, Ordering::Relaxed);
        }
    }

    fn rejects_metric(&self, scope: ScopeId, clauses: &[Vec<LabelTerm<'_>>]) -> bool {
        if self.metric_words.is_empty() {
            return false;
        }
        rejects_all(clauses, |name, value| {
            if name != b"__name__" {
                return false;
            }
            let (word, bits) = self.metric_word(scope, value);
            word.load(Ordering::Relaxed) & bits != bits
        })
    }

    pub(crate) fn new_version(self: &Arc<Self>) -> PostingVersion {
        PostingVersion {
            id: self.next_version.fetch_add(1, Ordering::Relaxed),
            cache: Arc::downgrade(self),
        }
    }

    pub(crate) fn candidates(
        self: &Arc<Self>,
        versions: &PostingVersions,
        tablet: TabletId,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        limit: usize,
        collect: impl FnOnce(&[u8], &[u8], usize) -> Option<Vec<SeriesId>>,
    ) -> Option<Vec<SeriesId>> {
        if self.rejects_metric(scope, clauses) {
            self.metric_rejects.fetch_add(1, Ordering::Relaxed);
            return Some(Vec::new());
        }
        let result = self.hot_candidates(versions, tablet, scope, clauses, limit, collect);
        if result.is_none() {
            self.scans.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    fn hot_candidates(
        self: &Arc<Self>,
        versions: &PostingVersions,
        tablet: TabletId,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        limit: usize,
        collect: impl FnOnce(&[u8], &[u8], usize) -> Option<Vec<SeriesId>>,
    ) -> Option<Vec<SeriesId>> {
        // One positive conjunct is a safe superset. Never restrict an OR by just one branch.
        let [terms] = clauses else { return None };
        let (name, value) = terms
            .iter()
            .filter_map(|term| match term {
                LabelTerm::Require {
                    name,
                    values: ValueSelector::Exact(value),
                } => Some((*name, *value)),
                _ => None,
            })
            .min_by_key(|(name, _)| *name == b"__name__")?;
        let budget = self.budget / 4
            - std::mem::size_of_val(&*self.metric_words)
            - std::mem::size_of_val(&*self.label_words);
        if name.len() + value.len() + 256 > budget {
            return None;
        }
        // Only carry terms covered by record_labels on every new definition.
        let hash = self.label_hash(tablet, scope, name, value);
        let previous = hash.and_then(|hash| versions.previous(hash));
        let version = previous.as_ref().unwrap_or(&versions.current);
        let key = Key {
            version: version.get_or_init(|| self.new_version()).id,
            scope,
            name: name.into(),
            value: value.into(),
        };
        let cached = {
            let mut hot = self.hot.lock().ok()?;
            match hot.get(&key) {
                Some(ids) if ids.len() > limit => return None,
                ids => ids.cloned(),
            }
        };
        let ids = if let Some(ids) = cached {
            ids.to_vec()
        } else {
            // Never hold the shared lock across a scan or cache a truncated result.
            let max_ids = (budget - key.charge(&[])) / size_of::<SeriesId>();
            let ids = collect(name, value, max_ids.min(limit))?;
            let posting = Arc::from(ids.as_slice());
            self.hot.lock().ok()?.put(key, posting, budget);
            ids
        };
        if let (Some(hash), None) = (hash, &previous) {
            versions.remember(hash, version);
        }
        Some(ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metric_filter_is_bounded_and_cannot_reject_on_collisions_or_empty_terms() {
        let scope = ScopeId(3);
        let choices = [b"absent".to_vec(), b"pressure".to_vec()];
        let query = [vec![LabelTerm::Require {
            name: b"__name__",
            values: ValueSelector::AnyOf(&choices),
        }]];
        let tiny = LabelCache::new(16);
        assert_eq!(tiny.stats().metric_filter_bytes, 0);
        assert!(!tiny.rejects_metric(scope, &query));
        let cache = LabelCache::new(usize::MAX);
        assert_eq!(cache.stats().metric_filter_bytes, 64 << 10);
        assert!(cache.rejects_metric(scope, &query));
        assert!(!cache.rejects_metric(scope, &[]));
        assert!(!cache.rejects_metric(scope, &[Vec::new()]));
        cache.record_metric(
            scope,
            &[CanonicalLabel::new("__name__", "pressure").unwrap()],
        );
        assert!(!cache.rejects_metric(scope, &query));
        for word in &cache.metric_words {
            word.store(u64::MAX, Ordering::Relaxed);
        }
        assert!(!cache.rejects_metric(ScopeId(42), &query));
    }

    #[test]
    fn label_misses_need_a_nonempty_positive_term_in_every_branch() {
        let tablet = TabletId(7);
        let scope = ScopeId(42);
        let cache = LabelCache::new(1 << 20);
        let require = |values| LabelTerm::Require {
            name: b"host",
            values,
        };
        let absent = || require(ValueSelector::Exact(b"missing"));
        let present = || require(ValueSelector::Exact("深圳".as_bytes()));
        let choices = [b"missing".to_vec(), "深圳".as_bytes().to_vec()];
        let misses = |clauses: &[Vec<LabelTerm<'_>>]| cache.rejects_labels(tablet, scope, clauses);
        assert_eq!(cache.stats().label_filter_bytes, 1 << 15);
        assert_eq!(LabelCache::new(4096).stats().label_filter_bytes, 0);
        assert!(misses(&[vec![absent()], vec![present()]]));
        assert!(!misses(&[]));
        assert!(!misses(&[vec![absent()], vec![]]));
        assert!(!misses(&[vec![require(ValueSelector::Exact(b""))]]));
        assert!(!misses(&[vec![require(ValueSelector::AnyOf(&[]))]]));
        assert!(!misses(&[vec![LabelTerm::Exclude {
            name: b"host",
            value: b"other"
        }]]));
        assert!(misses(&[vec![require(ValueSelector::AnyOf(&choices))]]));
        cache.record_labels(
            tablet,
            scope,
            &[CanonicalLabel::new("host", "深圳").unwrap()],
            &mut PostingVersions::default(),
        );
        assert!(!misses(&[vec![require(ValueSelector::AnyOf(&choices))]]));
        assert!(!misses(&[vec![absent()], vec![present()]]));
        for word in &cache.label_words {
            word.store(u64::MAX, Ordering::Relaxed);
        }
        assert!(!misses(&[vec![absent()]]));
        assert_eq!(cache.stats().label_rejects, 2);
    }

    #[test]
    fn a_carried_version_does_not_pin_an_evicted_posting() {
        let cache = Arc::new(LabelCache::new(1 << 20));
        let mut versions = PostingVersions::default();
        let read = |versions: &PostingVersions, value: &[u8], count: usize| {
            let terms = [vec![LabelTerm::Require {
                name: b"host",
                values: ValueSelector::Exact(value),
            }]];
            cache.candidates(
                versions,
                TabletId(1),
                ScopeId(2),
                &terms,
                usize::MAX,
                |_, _, max| {
                    (count > 0).then(|| (1..=max.min(count) as u64).map(SeriesId).collect())
                },
            )
        };
        assert_eq!(read(&versions, b"a", 1), Some(vec![SeriesId(1)]));
        let posting = {
            let hot = cache.hot.lock().unwrap();
            Arc::downgrade(&hot.entries.values().next().unwrap().1)
        };
        versions.advance();
        assert_eq!(read(&versions, b"a", 0), Some(vec![SeriesId(1)]));
        assert!(read(&versions, b"b", usize::MAX).is_some());
        assert_eq!(cache.stats().evictions, 1);
        assert!(posting.upgrade().is_none());
        assert_eq!(read(&versions, b"a", 0), None);
    }

    #[test]
    fn version_retirement_is_bounded_and_never_waits_for_a_cache_reader() {
        let cache = Arc::new(LabelCache::new(1 << 16));
        let fill = |version: &PostingVersions, count| {
            for value in 0..count {
                let bytes = [value];
                let terms = [vec![LabelTerm::Require {
                    name: b"host",
                    values: ValueSelector::Exact(&bytes),
                }]];
                assert_eq!(
                    cache.candidates(
                        version,
                        TabletId(1),
                        ScopeId(1),
                        &terms,
                        usize::MAX,
                        |_, _, _| Some(Vec::new())
                    ),
                    Some(Vec::new()),
                );
            }
        };
        let first = PostingVersions::default();
        let second = PostingVersions::default();
        fill(&first, 18);
        fill(&second, 1);
        drop(first);
        assert_eq!(cache.stats().evictions, 16);
        let second_id = second.current.get().unwrap().id;
        let held = cache.hot.lock().unwrap();
        drop(second);
        assert_eq!(held.entries.len(), 3);
        assert_eq!(held.entries.len(), held.order.len());
        assert_eq!(
            held.entries
                .keys()
                .filter(|key| key.version == second_id)
                .count(),
            1
        );
        assert_eq!(
            held.bytes,
            held.entries
                .keys()
                .map(|key| key.charge(&[]))
                .sum::<usize>()
        );
    }
}

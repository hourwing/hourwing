// SPDX-License-Identifier: Apache-2.0
//! A shared pool budget for the incremental label indexes and the hot postings of
//! directories that outgrow them. A cold miss is never evidence that a series is absent.

use crate::ids::{ScopeId, SeriesId};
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
    metric_hasher: RandomState,
    metric_rejects: AtomicU64,
    hot: Mutex<HotPostings>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct LabelCacheStats {
    pub budget: usize,
    pub eager_bytes: usize,
    pub hot_bytes: usize,
    pub metric_filter_bytes: usize,
    pub metric_rejects: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub demotions: u64,
    pub scans: u64,
}

/// A version is shared by all snapshots of exactly the same ID set.
#[derive(Debug)]
pub(crate) struct PostingVersion {
    id: u64,
    cache: Weak<LabelCache>,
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

    fn get(&mut self, key: &Key) -> Option<Arc<[SeriesId]>> {
        let Some((tick, ids)) = self.entries.get_mut(key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        let owned = self.order.remove(tick)?;
        self.tick += 1;
        *tick = self.tick;
        self.order.insert(*tick, owned);
        Some(ids.clone())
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

impl LabelCache {
    pub fn new(budget: usize) -> Self {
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
            metric_hasher: RandomState::new(),
            metric_rejects: AtomicU64::new(0),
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
            hits: hot.hits,
            misses: hot.misses,
            evictions: hot.evictions,
            demotions: self.demotions.load(Ordering::Relaxed),
            scans: self.scans.load(Ordering::Relaxed),
        }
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

    fn metric_word(&self, scope: ScopeId, value: &[u8]) -> (&AtomicU64, u64) {
        let hash = self.metric_hasher.hash_one((scope, value));
        let index = (hash >> 32) as usize % self.metric_words.len();
        let mask = 1u64 << (hash & 63) | 1u64 << ((hash >> 6) & 63) | 1u64 << ((hash >> 12) & 63);
        (&self.metric_words[index], mask)
    }

    /// Record before a new definition can be published, including after an
    /// index demotion. Bits set by an aborted branch only cause extra probes.
    pub(crate) fn record_metric(&self, scope: ScopeId, labels: &[CanonicalLabel]) {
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
        if self.metric_words.is_empty() || clauses.is_empty() {
            return false;
        }
        let absent = |value: &[u8]| {
            let (word, bits) = self.metric_word(scope, value);
            !value.is_empty() && word.load(Ordering::Relaxed) & bits != bits
        };
        // A disjunction needs independent negative evidence for every branch.
        clauses.iter().all(|terms| {
            terms.iter().any(|term| match term {
                LabelTerm::Require { name, values } if *name == b"__name__" => match values {
                    ValueSelector::Exact(value) => absent(value),
                    ValueSelector::AnyOf(choices) => {
                        !choices.is_empty() && choices.iter().all(|v| absent(v))
                    }
                    ValueSelector::Matching(_) => false,
                },
                _ => false,
            })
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
        version: &OnceLock<PostingVersion>,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        collect: impl FnOnce(&[u8], &[u8], usize) -> Option<Vec<SeriesId>>,
    ) -> Option<Vec<SeriesId>> {
        if self.rejects_metric(scope, clauses) {
            self.metric_rejects.fetch_add(1, Ordering::Relaxed);
            return Some(Vec::new());
        }
        let result = self.hot_candidates(version, scope, clauses, collect);
        if result.is_none() {
            self.scans.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    fn hot_candidates(
        self: &Arc<Self>,
        version: &OnceLock<PostingVersion>,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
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
        let budget = self.budget / 4 - std::mem::size_of_val(&*self.metric_words);
        if name.len() + value.len() + 256 > budget {
            return None;
        }
        let key = Key {
            version: version.get_or_init(|| self.new_version()).id,
            scope,
            name: name.into(),
            value: value.into(),
        };
        let cached = self.hot.lock().ok()?.get(&key);
        if let Some(ids) = cached {
            return Some(ids.to_vec());
        }
        // Do not hold a shared lock during a scan. Stop collecting oversized postings
        // and let the caller merge its time indexes and uncheckpointed rows instead.
        let max_ids = (budget - key.charge(&[])) / size_of::<SeriesId>();
        let ids = collect(name, value, max_ids)?;
        let posting = Arc::from(ids.as_slice());
        self.hot.lock().ok()?.put(key, posting, budget);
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
    fn version_retirement_is_bounded_and_never_waits_for_a_cache_reader() {
        let cache = Arc::new(LabelCache::new(1 << 16));
        let fill = |version: &OnceLock<PostingVersion>, count| {
            for value in 0..count {
                let bytes = [value];
                let terms = [vec![LabelTerm::Require {
                    name: b"host",
                    values: ValueSelector::Exact(&bytes),
                }]];
                assert_eq!(
                    cache.candidates(version, ScopeId(1), &terms, |_, _, _| Some(Vec::new())),
                    Some(Vec::new()),
                );
            }
        };
        let first = OnceLock::new();
        let second = OnceLock::new();
        fill(&first, 18);
        fill(&second, 1);
        drop(first);
        assert_eq!(cache.stats().evictions, 16);
        let second_id = second.get().unwrap().id;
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

// SPDX-License-Identifier: Apache-2.0
//! One scoped entity on one logical snapshot. Metric and extra label filters
//! can change on each read. Only the build touches Pod/instance postings.

use super::{
    hits_for, placement_at, reserve, Entity, EntityError, EntityHistory, EntityQuery, Hit,
    PodPlacement, Result, Symbol,
};
use crate::{
    LabelTerm, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesId, TimeRange, ValueSelector,
};
use std::mem::size_of;
use std::sync::{Arc, Weak};

// Sparse 64-bit words keep the slot and all 48 local bits. Unlike an
// allocator-backed container per high key, even isolated bits have a known
// cost before allocation. Zero words are omitted.
struct Word {
    base: u64,
    bits: u64,
}

fn base(id: SeriesId) -> u64 {
    id.0 & !63
}

fn bit(id: SeriesId) -> u64 {
    1u64 << (id.0 & 63)
}

/// A candidate bitmap across metrics, with separate time-ordered ownership
/// segments. The directory is weakly identified so a restart or COW branch
/// cannot reuse these IDs, even if every numeric field agrees. Neither the
/// directory payload nor any part, page or staging row is held alive.
pub struct EntityBitmap<'a> {
    history: &'a EntityHistory,
    entity: Entity<&'a str>,
    directory: Weak<ReplicaSeriesDirectory>,
    watermark: ReadWatermark,
    window: TimeRange,
    words: Vec<Word>,
    hits: Vec<Hit>,
    cardinality: usize,
    max_windows: usize,
}

// Weak retains the allocation (two counters and inline directory) even
// after the final strong reference releases the nested payloads.
const FIXED_BYTES: usize =
    size_of::<EntityBitmap<'static>>() + size_of::<([usize; 2], ReplicaSeriesDirectory)>();

impl<'a> EntityBitmap<'a> {
    pub fn contains(&self, id: SeriesId) -> bool {
        self.words
            .binary_search_by_key(&base(id), |word| word.base)
            .is_ok_and(|at| self.words[at].bits & bit(id) != 0)
    }

    /// Ascending, distinct physical IDs. A definition need not have a
    /// committed sample in the window. The selected reader decides that.
    pub fn ids(&self) -> impl Iterator<Item = SeriesId> + '_ {
        self.words.iter().flat_map(|word| {
            let mut bits = word.bits;
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let id = word.base + u64::from(bits.trailing_zeros());
                bits &= bits - 1;
                Some(SeriesId(id))
            })
        })
    }

    pub fn windows(&self, id: SeriesId) -> impl Iterator<Item = TimeRange> + '_ {
        hits_for(&self.hits, id).iter().map(|hit| hit.range)
    }

    pub fn placement_at(&self, id: SeriesId, ts: i64) -> Option<PodPlacement<'a>> {
        placement_at(self.history, &self.hits, id, ts)
    }

    /// Capacity for the selected reader's single reusable window vector.
    pub fn max_windows(&self) -> usize {
        self.max_windows
    }

    pub fn retained_bytes(&self) -> usize {
        FIXED_BYTES
            + self.words.capacity() * size_of::<Word>()
            + self.hits.capacity() * size_of::<Hit>()
    }

    /// Total allowance needed for one read, including the retained index,
    /// its candidate slice and the largest per-ID window list.
    pub fn read_bytes(&self) -> usize {
        self.page_read_bytes(self.cardinality)
    }

    /// Allowance for a paged read with one reusable ID buffer. Pass
    /// `page.capacity()` to include every slot, even when the page is empty.
    pub fn page_read_bytes(&self, capacity: usize) -> usize {
        self.retained_bytes()
            .saturating_add(capacity.saturating_mul(size_of::<SeriesId>()))
            .saturating_add(self.max_windows * size_of::<TimeRange>())
    }

    /// Check the complete logical snapshot before exposing candidates to a
    /// reader. No identity from a different directory can qualify by value.
    pub fn select_ids(
        &self,
        directory: &Arc<ReplicaSeriesDirectory>,
        scope: ScopeId,
        watermark: ReadWatermark,
        window: TimeRange,
        query: EntityQuery<'_>,
    ) -> Result<Vec<SeriesId>> {
        let (mut remaining, candidates) =
            self.checked_candidates(directory, scope, watermark, window, query)?;
        let mut ids = reserve(self.cardinality, &mut remaining)?;
        ids.extend(candidates.flatten());
        Ok(ids)
    }

    /// Start one ascending scan bound to this bitmap, directory and query.
    /// Call the returned function with a reusable Vec. Each call clears it
    /// and stops at its capacity or after inspecting `max_scan` candidates.
    /// Both limits must be positive. The buffer never grows. A rejected
    /// capacity consumes no candidates, so a smaller buffer can be retried.
    ///
    /// The return value counts candidates inspected, including misses.
    /// Continue on an empty page if this count is positive. Zero means EOF.
    pub fn select_id_pages<'q>(
        &'q self,
        directory: &'q Arc<ReplicaSeriesDirectory>,
        scope: ScopeId,
        watermark: ReadWatermark,
        window: TimeRange,
        query: EntityQuery<'q>,
        max_scan: usize,
    ) -> Result<impl FnMut(&mut Vec<SeriesId>) -> Result<usize> + 'q> {
        let (remaining, mut candidates) =
            self.checked_candidates(directory, scope, watermark, window, query)?;
        if max_scan == 0 {
            return Err(EntityError::InvalidInput);
        }
        let max_ids = remaining / size_of::<SeriesId>();
        Ok(move |page: &mut Vec<SeriesId>| {
            page.clear();
            if page.capacity() == 0 {
                return Err(EntityError::InvalidInput);
            }
            if page.capacity() > max_ids {
                return Err(EntityError::Budget);
            }
            let mut scanned = 0;
            for candidate in candidates.by_ref().take(max_scan) {
                scanned += 1;
                if let Some(id) = candidate {
                    page.push(id);
                    if page.len() == page.capacity() {
                        break;
                    }
                }
            }
            Ok(scanned)
        })
    }

    // Yield misses as None so the scan limit counts rejected candidates too.
    fn checked_candidates<'q>(
        &'q self,
        directory: &'q Arc<ReplicaSeriesDirectory>,
        scope: ScopeId,
        watermark: ReadWatermark,
        window: TimeRange,
        query: EntityQuery<'q>,
    ) -> Result<(usize, impl Iterator<Item = Option<SeriesId>> + 'q)> {
        if scope != self.history.scope {
            return Err(EntityError::ScopeMismatch);
        }
        if self.watermark != watermark
            || self.window != window
            || self.entity != query.entity
            || !self.directory.ptr_eq(&Arc::downgrade(directory))
        {
            return Err(EntityError::InvalidInput);
        }
        query.validate(window)?;
        let remaining = query
            .max_bytes
            .checked_sub(self.page_read_bytes(0))
            .ok_or(EntityError::Budget)?;
        let candidates = self.ids().map(move |id| {
            if !directory.matches_metric_visible(id, scope, watermark, query.metric) {
                return None;
            }
            let mut matched = 0;
            if !query.labels.is_empty() {
                directory.visit_labels(id, |name, value| {
                    matched += query
                        .labels
                        .iter()
                        .filter(|&&pair| pair == (name, value))
                        .count();
                    true
                });
            }
            (matched == query.labels.len()).then_some(id)
        });
        Ok((remaining, candidates))
    }
}

#[derive(Default)]
struct Aliases {
    pod: Option<Symbol>,
    instance: Option<Symbol>,
    uid: Option<Symbol>,
}

impl EntityHistory {
    // A shared/queued posting or a fingerprint collision can supply a
    // foreign ID. Decode its identity once, including both UID spellings.
    fn visible_aliases(
        &self,
        directory: &ReplicaSeriesDirectory,
        watermark: ReadWatermark,
        id: SeriesId,
    ) -> Option<Aliases> {
        if !directory
            .known_series_origin(self.scope, id)
            .ok()?
            .is_visible_at(watermark)
        {
            return None;
        }
        let mut aliases = Aliases::default();
        let mut namespace = None;
        let mut cluster = None;
        let mut consistent = true;
        directory.visit_labels(id, |name, value| {
            match name {
                "namespace" => namespace = Some(self.symbol(value)),
                "cluster" => cluster = Some(self.symbol(value)),
                "pod" => aliases.pod = Some(self.symbol(value)),
                "instance" => aliases.instance = Some(self.symbol(value)),
                "uid" | "pod_uid" => {
                    let uid = self.symbol(value);
                    consistent = aliases.uid.is_none_or(|prior| prior == uid);
                    aliases.uid = Some(uid);
                }
                _ => {}
            }
            consistent
        });
        (consistent && namespace == Some(self.namespace) && cluster == self.cluster)
            .then_some(aliases)
    }

    /// Build only the requested entity and time span. Group by interned
    /// alias first, so repeated generations share one exact lookup per
    /// distinct Pod name (or address). Do not derive membership from mutable
    /// part summaries. The same cut may be read after physical compaction.
    ///
    /// `max_bytes` must cover the build peak and the retained index plus
    /// one scan's ID and window buffers. The history and storage pin have
    /// their own budgets. No partial bitmap escapes a failed admission.
    pub fn build_bitmap<'a>(
        &'a self,
        directory: &Arc<ReplicaSeriesDirectory>,
        scope: ScopeId,
        watermark: ReadWatermark,
        window: TimeRange,
        entity: Entity<&'a str>,
        max_bytes: usize,
    ) -> Result<EntityBitmap<'a>> {
        if scope != self.scope {
            return Err(EntityError::ScopeMismatch);
        }
        if window.min_ts > window.max_ts {
            return Err(EntityError::InvalidInput);
        }
        let payload = max_bytes
            .checked_sub(FIXED_BYTES)
            .ok_or(EntityError::Budget)?;
        let mut hits = self.bitmap_hits(directory, watermark, window, entity, payload)?;
        hits.sort_unstable_by_key(|h| (h.id, h.range.min_ts));
        let mut remaining = payload - hits.capacity() * size_of::<Hit>();
        let same_word = |a: &Hit, b: &Hit| base(a.id) == base(b.id);
        let mut words = reserve(hits.chunk_by(same_word).count(), &mut remaining)?;
        let mut cardinality = 0;
        let mut max_windows = 0;
        for block in hits.chunk_by(same_word) {
            let mut bits = 0;
            for spans in block.chunk_by(|a, b| a.id == b.id) {
                if spans
                    .windows(2)
                    .any(|pair| pair[0].range.max_ts >= pair[1].range.min_ts)
                {
                    return Err(EntityError::AmbiguousHistory);
                }
                bits |= bit(spans[0].id);
                cardinality += 1;
                max_windows = max_windows.max(spans.len());
            }
            words.push(Word {
                base: base(block[0].id),
                bits,
            });
        }
        let bitmap = EntityBitmap {
            history: self,
            entity,
            directory: Arc::downgrade(directory),
            watermark,
            window,
            words,
            hits,
            cardinality,
            max_windows,
        };
        if bitmap.read_bytes() > max_bytes {
            return Err(EntityError::Budget);
        }
        Ok(bitmap)
    }

    fn bitmap_hits(
        &self,
        directory: &ReplicaSeriesDirectory,
        watermark: ReadWatermark,
        window: TimeRange,
        entity: Entity<&str>,
        mut bytes: usize,
    ) -> Result<Vec<Hit>> {
        let by_instance = matches!(entity, Entity::Instance(_));
        let alias = |&id: &u32| {
            let p = &self.paths[id as usize];
            if by_instance {
                p.instance
            } else {
                p.pod
            }
        };
        let mut paths = reserve(self.paths_in(entity, window).count(), &mut bytes)?;
        paths.extend(self.paths_in(entity, window).map(|(id, _)| id));
        paths.sort_unstable_by_key(alias);
        let mut hits = Vec::new();
        for group in paths.chunk_by(|a, b| alias(a) == alias(b)) {
            let symbol = alias(&group[0]);
            let name = if by_instance { "instance" } else { "pod" };
            let posting = exact_posting(
                directory,
                self.scope,
                name,
                self.text(symbol),
                bytes - hits.capacity() * size_of::<Hit>(),
            )?;
            let capacity = (bytes - posting.capacity() * size_of::<SeriesId>()) / size_of::<Hit>();
            for id in posting {
                let Some(labels) = self.visible_aliases(directory, watermark, id) else {
                    continue;
                };
                let actual = if by_instance {
                    labels.instance
                } else {
                    labels.pod
                };
                if actual != Some(symbol) {
                    continue;
                }
                for &path in group {
                    let p = &self.paths[path as usize];
                    if labels.pod.is_some_and(|s| s != p.pod)
                        || labels.instance.is_some_and(|s| s != p.instance)
                        || labels.uid.is_some_and(|s| s != p.pod_uid)
                    {
                        continue;
                    }
                    let range = p.range.intersect(window).ok_or(EntityError::InvalidInput)?;
                    push_hit(&mut hits, capacity, Hit { id, path, range })?;
                }
            }
        }
        Ok(hits)
    }
}

fn push_hit(hits: &mut Vec<Hit>, capacity: usize, hit: Hit) -> Result<()> {
    if hits.len() == hits.capacity() {
        // During relocation both buffers may coexist with the complete
        // posting and paths. The caller already charged those two vectors.
        let old = hits.capacity();
        let available = capacity.checked_sub(old).ok_or(EntityError::Budget)?;
        let next = old.saturating_mul(2).max(4).min(available);
        if next <= old {
            return Err(EntityError::Budget);
        }
        hits.try_reserve_exact(next - old)
            .map_err(|_| EntityError::Budget)?;
        if hits.capacity() > available {
            return Err(EntityError::Budget);
        }
    }
    hits.push(hit);
    Ok(())
}

fn exact_posting(
    directory: &ReplicaSeriesDirectory,
    scope: ScopeId,
    name: &str,
    value: &str,
    bytes: usize,
) -> Result<Vec<SeriesId>> {
    // The eager/paged path grows a Vec geometrically. Cover both the old
    // buffer and a doubled replacement, including its minimum capacity.
    let scratch = bytes
        .checked_sub(size_of::<LabelTerm<'_>>())
        .ok_or(EntityError::Budget)?;
    let limit = scratch / (3 * size_of::<SeriesId>());
    if limit < 4 {
        return Err(EntityError::Budget);
    }
    let terms = [vec![LabelTerm::Require {
        name: name.as_bytes(),
        values: ValueSelector::Exact(value.as_bytes()),
    }]];
    let mut oversized = false;
    if let Some(ids) = directory.label_index.candidates_if(scope, &terms, |n| {
        oversized = n > limit;
        !oversized
    }) {
        return (ids.capacity() <= 2 * limit)
            .then_some(ids)
            .ok_or(EntityError::Budget);
    }
    if oversized {
        return Err(EntityError::Budget);
    }
    // Only copy an already-hot posting. Charge the short-lived owned cache
    // key as well. A cold miss must never trigger a directory scan.
    let available = scratch
        .checked_sub(name.len() + value.len())
        .ok_or(EntityError::Budget)?;
    let max = limit.min(available / size_of::<SeriesId>());
    directory
        .cached_candidates(scope, &terms, max, true, || false)
        .filter(|ids| ids.capacity() <= max)
        .ok_or(EntityError::PostingUnavailable)
}

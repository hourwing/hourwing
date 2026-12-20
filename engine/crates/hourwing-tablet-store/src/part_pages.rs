// SPDX-License-Identifier: Apache-2.0
//! Page indexes of immutable parts, shared by reads within a byte budget.
//!
//! A read needs each part's series bitmap, per-series time bounds and page index. The catalog
//! keeps the first two in memory, but the page index is only on disk, and decoding it means
//! decompressing the whole part index: milliseconds per part at a million series. Parts never
//! change, so the decoded pages are cached. On a miss they are decoded from the read's pinned
//! handle, and the rest of the decoded index must equal the catalog's copy. Each entry also keeps
//! a stamp of the catalog metadata. Only the same immutable index pair and layout
//! can reuse the pages. All decoding and row comparisons happen outside the mutex.

use crate::codec::{decode_samples_page_filtered, PageIndexEntry};
use crate::l0_part::L0PartReader;
use crate::l1_part::L1PartReader;
use hourwing_faultfs::{read_exact_at, File};
use hourwing_tablet_contract::coverage::TimeRange;
use hourwing_tablet_contract::engine::TimedSample;
use hourwing_tablet_contract::error::{ContractError, Result};
use hourwing_tablet_contract::ids::{OriginSeq, ScopeId, SeriesId, TabletId};
use hourwing_tablet_contract::parts::{
    L0PartMeta, L0ScopeSection, SeriesIndexStamp, SeriesTimeIndex, SingleScopePartMeta,
    SlotLocalBounds,
};
use parking_lot::Mutex;
use std::collections::{BTreeMap, VecDeque};
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

static QUERY_CANDIDATES_EXAMINED: AtomicU64 = AtomicU64::new(0);
static QUERY_PART_PAGES_READ: AtomicU64 = AtomicU64::new(0);

/// Process-wide counters for storage query candidate and data-page work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueryWorkStats {
    pub candidates_examined: u64,
    pub part_pages_read: u64,
}

pub fn query_work_stats() -> QueryWorkStats {
    QueryWorkStats {
        candidates_examined: QUERY_CANDIDATES_EXAMINED.load(Ordering::Relaxed),
        part_pages_read: QUERY_PART_PAGES_READ.load(Ordering::Relaxed),
    }
}

#[inline]
pub(crate) fn record_candidates_examined(count: u64) {
    if count != 0 {
        QUERY_CANDIDATES_EXAMINED.fetch_add(count, Ordering::Relaxed);
    }
}

/// Pages of about 400 parts of a million samples each.
pub const DEFAULT_PART_PAGES_CACHE_BYTES: usize = 64 << 20;

/// The page index of one scope's rows in one part.
#[derive(Debug)]
pub struct PartPages {
    pages: Vec<PageIndexEntry>,
    location: Location,
    stamp: Stamp,
    slot_bounds: OnceLock<Box<SlotLocalBounds>>,
}

#[derive(Clone, Copy, Debug)]
enum Location {
    /// Page offsets are relative to the section's page block.
    L0 { page_offset: u64, page_len: u64 },
    /// Pages end where the part metadata starts.
    L1 { pages_end: u64 },
}

#[derive(Debug, PartialEq, Eq)]
enum Layout {
    L0 {
        page_offset: u64,
        page_len: u64,
        index_offset: u64,
        index_len: u64,
        exemplar_offset: u64,
        exemplar_len: u64,
    },
    L1 {
        level: u8,
        hash_shard: (u16, u8),
    },
}

#[derive(Debug, PartialEq, Eq)]
struct Stamp {
    tablet_id: TabletId,
    magic: [u8; 8],
    layout: Layout,
    time_range: TimeRange,
    sample_count: u64,
    exemplar_count: u64,
    min_origin: OriginSeq,
    max_origin: OriginSeq,
    index: SeriesIndexStamp,
}

impl Stamp {
    fn l0(meta: &L0PartMeta, section: &L0ScopeSection) -> Self {
        Self {
            tablet_id: meta.tablet_id,
            magic: meta.magic,
            layout: Layout::L0 {
                page_offset: section.page_offset,
                page_len: section.page_len,
                index_offset: section.index_offset,
                index_len: section.index_len,
                exemplar_offset: section.exemplar_offset,
                exemplar_len: section.exemplar_len,
            },
            time_range: section.section_time_range,
            sample_count: section.sample_count,
            exemplar_count: section.exemplar_count,
            min_origin: section.min_origin,
            max_origin: section.max_origin,
            index: section
                .series_bitmap
                .index_stamp(&section.series_time_bounds),
        }
    }

    fn l1(meta: &SingleScopePartMeta) -> Self {
        Self {
            tablet_id: meta.tablet_id,
            magic: meta.magic,
            layout: Layout::L1 {
                level: meta.level,
                hash_shard: meta.hash_shard,
            },
            time_range: meta.time_window,
            sample_count: meta.sample_count,
            exemplar_count: meta.exemplar_count,
            min_origin: meta.min_origin,
            max_origin: meta.max_origin,
            index: meta.series_bitmap.index_stamp(&meta.series_time_bounds),
        }
    }
}

impl PartPages {
    pub fn pages(&self) -> &[PageIndexEntry] {
        &self.pages
    }

    /// Lazily compute and cache per-slot `[min_local, max_local]` bounds for
    /// this part from its catalog `SeriesTimeIndex`, merging into `out`.
    pub fn merge_slot_bounds(&self, index: &SeriesTimeIndex, out: &mut SlotLocalBounds) {
        let bounds = self
            .slot_bounds
            .get_or_init(|| Box::new(index.slot_local_bounds()));
        out.merge_from(bounds);
    }

    fn heap_bytes(&self) -> usize {
        // Self includes the Weak handles. Account separately for allocations
        // that cannot be freed until those handles are dropped.
        size_of::<Self>()
            + self.pages.capacity() * size_of::<PageIndexEntry>()
            + self.stamp.index.retained_bytes()
    }

    /// Reads and verifies one page of this part from `file` and appends the rows of the series
    /// `keep` accepts to `out`.
    pub fn read_rows(
        &self,
        file: &impl File,
        page: &PageIndexEntry,
        buffers: &mut PageBuffers,
        keep: impl FnMut(SeriesId) -> bool,
        out: &mut Vec<TimedSample>,
    ) -> Result<()> {
        let end = page
            .rel_offset
            .checked_add(u64::from(page.byte_len))
            .ok_or(ContractError::CorruptFormat("page read overflow"))?;
        let offset = match self.location {
            Location::L0 {
                page_offset,
                page_len,
            } if end <= page_len => page_offset
                .checked_add(page.rel_offset)
                .ok_or(ContractError::CorruptFormat("L0 page offset overflow"))?,
            Location::L1 { pages_end } if end <= pages_end => page.rel_offset,
            _ => return Err(ContractError::CorruptFormat("page read out of bounds")),
        };
        buffers.frame.resize(page.byte_len as usize, 0);
        read_exact_at(file, &mut buffers.frame, offset)
            .map_err(|e| ContractError::StorageIo(format!("read data page: {e}")))?;
        QUERY_PART_PAGES_READ.fetch_add(1, Ordering::Relaxed);
        decode_samples_page_filtered(page, &buffers.frame, &mut buffers.raw, keep, out)
    }
}

/// Reusable frame and decompression buffers for [`PartPages::read_rows`].
#[derive(Debug, Default)]
pub struct PageBuffers {
    frame: Vec<u8>,
    raw: Vec<u8>,
}

/// A `keep` predicate for [`PartPages::read_rows`] accepting the series in ascending `ids` from
/// `first`, or every series when `ids` is `None`. Runs arrive in ascending order.
pub fn keep_listed(ids: Option<&[SeriesId]>, first: SeriesId) -> impl FnMut(SeriesId) -> bool + '_ {
    let mut rest = ids.map(|ids| &ids[ids.partition_point(|id| *id < first)..]);
    move |sid| match &mut rest {
        None => true,
        Some(rest) => {
            // A dense posting usually advances by one entry per run. Keep
            // binary search for a jump across many unrelated series.
            let Some((&next, tail)) = rest.split_first() else {
                return false;
            };
            if next >= sid {
                return next == sid;
            }
            *rest = if tail.first().is_some_and(|id| *id < sid) {
                &tail[tail.partition_point(|id| *id < sid)..]
            } else {
                tail
            };
            rest.first() == Some(&sid)
        }
    }
}

fn mismatch() -> ContractError {
    ContractError::CorruptFormat("part index disagrees with its catalog metadata")
}

type Key = (u64, ScopeId);

/// Least-recently-used page indexes keyed by part ID and scope.
#[derive(Debug)]
pub struct PartPagesCache {
    budget: usize,
    state: Mutex<CacheState>,
}

#[derive(Debug, Default)]
struct CacheState {
    entries: BTreeMap<Key, (Arc<PartPages>, u64)>,
    partials: usize,
    lookups: usize,
    lookup_misses: u64,
    /// `(tick, key)` in use order. A use that a later use replaced is skipped on eviction.
    order: VecDeque<(u64, Key)>,
    tick: u64,
    bytes: usize,
    hits: u64,
    misses: u64,
}

/// Occupancy and hit counters of a [`PartPagesCache`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PartPagesCacheStats {
    pub entries: usize,
    /// Includes scan-local lookups and small reusable partials.
    pub bytes: usize,
    pub budget: usize,
    pub hits: u64,
    pub misses: u64,
    pub lookup_bytes: usize,
    pub lookup_misses: u64,
    pub partial_bytes: usize,
}

/// A stored result must release its buffers before returning this credit.
pub struct PartialCharge {
    cache: Arc<PartPagesCache>,
    bytes: usize,
}

impl Drop for PartialCharge {
    fn drop(&mut self) {
        self.cache.state.lock().partials -= self.bytes;
    }
}

/// Temporary rate lookups share the page cache, never the memory needed
/// by a concurrent reader to return its samples. No lookup survives a scan.
pub(crate) struct PageLookups {
    cache: Arc<PartPagesCache>,
    bytes: usize,
}

impl PageLookups {
    pub(crate) fn resize(&mut self, bytes: usize) -> bool {
        if bytes == self.bytes {
            return true;
        }
        let mut state = self.cache.state.lock();
        let others = state.lookups - self.bytes;
        let limit = (self.cache.budget / 8).min(8 << 20);
        if bytes > limit - others {
            state.lookup_misses = state.lookup_misses.saturating_add(1);
            return false;
        }
        state.lookups = others + bytes;
        self.bytes = bytes;
        state.evict(self.cache.budget);
        state.compact_order();
        true
    }
}

impl Drop for PageLookups {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.cache.state.lock().lookups -= self.bytes;
        }
    }
}

impl PartPagesCache {
    pub(crate) fn charge_partial(self: &Arc<Self>, bytes: usize) -> Option<PartialCharge> {
        let mut state = self.state.lock();
        let limit = (self.budget / 32).min(2 << 20);
        if bytes == 0 || bytes > limit - state.partials {
            return None;
        }
        state.partials += bytes;
        state.evict(self.budget);
        state.compact_order();
        Some(PartialCharge {
            cache: Arc::clone(self),
            bytes,
        })
    }

    pub(crate) fn lookups(self: &Arc<Self>) -> PageLookups {
        PageLookups {
            cache: Arc::clone(self),
            bytes: 0,
        }
    }

    pub fn new(budget: usize) -> Self {
        Self {
            budget,
            state: Mutex::default(),
        }
    }

    /// Pages of the `scope` section of an L0 part, decoded from `file` on a miss.
    pub fn l0<Fl: File>(
        &self,
        meta: &L0PartMeta,
        scope: ScopeId,
        file: Fl,
    ) -> Result<(Arc<PartPages>, Fl)> {
        let section = meta.section_for_scope(scope).ok_or_else(mismatch)?;
        if &meta.magic != hourwing_tablet_contract::format::L0_PART_MAGIC {
            return Err(mismatch());
        }
        let stamp = Stamp::l0(meta, section);
        if let Some(hit) = self.lookup((meta.part_id, scope), &stamp) {
            return Ok((hit, file));
        }
        let reader = L0PartReader::open(file)?;
        let summary = *reader.summary_for_scope(scope).ok_or_else(mismatch)?;
        let index = reader.read_section_index(scope)?.ok_or_else(mismatch)?;
        if reader.part_id() != meta.part_id
            || reader.tablet_id() != meta.tablet_id
            || summary.page_offset != section.page_offset
            || summary.page_len != section.page_len
            || summary.index_offset != section.index_offset
            || summary.index_len != section.index_len
            || summary.exemplar_offset != section.exemplar_offset
            || summary.exemplar_len != section.exemplar_len
            || summary.exemplar_count != section.exemplar_count
            || summary.section_time_range != section.section_time_range
            || summary.sample_count != section.sample_count
            || summary.min_origin != section.min_origin
            || summary.max_origin != section.max_origin
            // The reader checked every bitmap ID against the decoded rows.
            // Full row equality also proves membership for a shared index.
            || (!section.series_bitmap.shares_index(&section.series_time_bounds)
                && index.series_bitmap != section.series_bitmap)
            || !index
                .series_time_bounds
                .iter()
                .copied()
                .eq(section.series_time_bounds.iter())
        {
            return Err(mismatch());
        }
        let pages = Arc::new(PartPages {
            pages: index.pages,
            location: Location::L0 {
                page_offset: summary.page_offset,
                page_len: summary.page_len,
            },
            stamp,
            slot_bounds: OnceLock::new(),
        });
        self.insert((meta.part_id, scope), Arc::clone(&pages));
        Ok((pages, reader.into_file()))
    }

    /// Pages of an L1 part, decoded from `file` on a miss.
    pub fn l1<Fl: File>(
        &self,
        meta: &SingleScopePartMeta,
        file: Fl,
    ) -> Result<(Arc<PartPages>, Fl)> {
        let stamp = Stamp::l1(meta);
        if let Some(hit) = self.lookup((meta.part_id, meta.scope_id), &stamp) {
            return Ok((hit, file));
        }
        let reader = L1PartReader::open(file)?;
        let (mut disk, pages, pages_end, file) = reader.into_parts();
        if meta.series_bitmap.shares_index(&meta.series_time_bounds) {
            // Both ID sets are proven identical to their own bounds. Let the
            // full metadata comparison below read the catalog's pages once.
            disk.series_bitmap = meta.series_bitmap.clone();
        }
        if &disk != meta {
            return Err(mismatch());
        }
        let pages = Arc::new(PartPages {
            pages,
            location: Location::L1 { pages_end },
            stamp,
            slot_bounds: OnceLock::new(),
        });
        self.insert((meta.part_id, meta.scope_id), Arc::clone(&pages));
        Ok((pages, file))
    }

    /// Read-only cache peek without touching hit/miss statistics.
    pub(crate) fn peek_l0(
        &self,
        meta: &L0PartMeta,
        section: &L0ScopeSection,
    ) -> Option<Arc<PartPages>> {
        let stamp = Stamp::l0(meta, section);
        let state = self.state.lock();
        state
            .entries
            .get(&(meta.part_id, section.scope_id))
            .filter(|(pages, _)| pages.stamp == stamp)
            .map(|(pages, _)| Arc::clone(pages))
    }

    /// Read-only cache peek without touching hit/miss statistics.
    pub(crate) fn peek_l1(&self, meta: &SingleScopePartMeta) -> Option<Arc<PartPages>> {
        let stamp = Stamp::l1(meta);
        let state = self.state.lock();
        state
            .entries
            .get(&(meta.part_id, meta.scope_id))
            .filter(|(pages, _)| pages.stamp == stamp)
            .map(|(pages, _)| Arc::clone(pages))
    }

    fn lookup(&self, key: Key, stamp: &Stamp) -> Option<Arc<PartPages>> {
        let mut state = self.state.lock();
        state.tick += 1;
        let tick = state.tick;
        let found = match state.entries.get_mut(&key) {
            Some((pages, used)) if &pages.stamp == stamp => {
                *used = tick;
                Some(Arc::clone(pages))
            }
            _ => None,
        };
        if found.is_some() {
            state.order.push_back((tick, key));
            state.hits += 1;
            state.compact_order();
        } else {
            state.misses += 1;
        }
        found
    }

    fn insert(&self, key: Key, pages: Arc<PartPages>) {
        let bytes = pages.heap_bytes();
        let mut state = self.state.lock();
        if bytes > self.budget - state.lookups - state.partials {
            return;
        }
        state.tick += 1;
        let tick = state.tick;
        if let Some((old, _)) = state.entries.insert(key, (pages, tick)) {
            state.bytes -= old.heap_bytes();
        }
        state.bytes += bytes;
        state.order.push_back((tick, key));
        state.evict(self.budget);
        state.compact_order();
    }

    /// Drops the pages of parts that are no longer live. Reads holding them keep their copies.
    pub fn retain_parts(&self, live: impl Fn(u64) -> bool) {
        self.retain_tablet_parts(|_, part| live(part));
    }

    pub(crate) fn retain_tablet_parts(&self, live: impl Fn(TabletId, u64) -> bool) {
        let mut state = self.state.lock();
        let CacheState { entries, bytes, .. } = &mut *state;
        entries.retain(|&(part_id, _), (pages, _)| {
            let keep = live(pages.stamp.tablet_id, part_id);
            if !keep {
                *bytes -= pages.heap_bytes();
            }
            keep
        });
        state.compact_order();
    }

    pub fn stats(&self) -> PartPagesCacheStats {
        let state = self.state.lock();
        PartPagesCacheStats {
            entries: state.entries.len(),
            bytes: state.bytes + state.lookups + state.partials,
            partial_bytes: state.partials,
            budget: self.budget,
            hits: state.hits,
            misses: state.misses,
            lookup_bytes: state.lookups,
            lookup_misses: state.lookup_misses,
        }
    }
}

impl CacheState {
    fn evict(&mut self, budget: usize) {
        while self.bytes > budget - self.lookups - self.partials {
            let Some((used, victim)) = self.order.pop_front() else {
                break;
            };
            if self
                .entries
                .get(&victim)
                .is_some_and(|(_, last)| *last == used)
            {
                if let Some((evicted, _)) = self.entries.remove(&victim) {
                    self.bytes -= evicted.heap_bytes();
                }
            }
        }
    }

    /// Keeps the use queue proportional to the live entries.
    fn compact_order(&mut self) {
        if self.order.len() > 2 * self.entries.len() + 64 {
            let entries = &self.entries;
            self.order
                .retain(|(used, key)| entries.get(key).is_some_and(|(_, last)| last == used));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::l0_part::write_l0_part_file;
    use crate::l1_part::{write_l1_part_file, L1PartBuildParams};
    use hourwing_faultfs::{CrashFs, Fs, Open};
    use hourwing_tablet_contract::ids::{Epoch, SeriesId, SlotId, TabletId, TabletSeq};
    use hourwing_tablet_contract::SampleValue;
    use std::path::Path;

    fn samples(rows: u64, seq: u64) -> Vec<TimedSample> {
        (0..rows)
            .map(|n| TimedSample {
                series_id: SeriesId::encode(SlotId(0), 1 + n).unwrap(),
                timestamp_ms: n as i64,
                start_timestamp_ms: 0,
                value: SampleValue::Float(n as f64),
                origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
            })
            .collect()
    }

    fn part(fs: &CrashFs, part_id: u64, rows: u64, seq: u64) -> SingleScopePartMeta {
        let params = L1PartBuildParams {
            part_id,
            level: 1,
            tablet_id: TabletId(1),
            scope_id: ScopeId(1),
            hash_shard: (0, 0),
            zstd_level: 1,
        };
        let path = Path::new("/p").join(format!("{part_id}-{seq}"));
        write_l1_part_file(fs, &path, params, samples(rows, seq)).unwrap()
    }

    fn open(fs: &CrashFs, meta: &SingleScopePartMeta) -> hourwing_faultfs::CrashFile {
        let seq = meta.max_origin.tablet_seq;
        let path = Path::new("/p").join(format!("{}-{seq}", meta.part_id));
        fs.open(&path, Open::READ).unwrap()
    }

    #[test]
    fn warm_l1_rechecks_changed_ids_bounds_and_layout_without_losing_the_old_hit() {
        let fs = CrashFs::new();
        fs.mkdir(Path::new("/p")).unwrap();
        let original = part(&fs, 1, 2, 1);
        let cache = PartPagesCache::new(1 << 20);
        let get = |meta: &SingleScopePartMeta| cache.l1(meta, open(&fs, &original));
        let pages = get(&original).unwrap().0;
        assert!(Arc::ptr_eq(&pages, &get(&original.clone()).unwrap().0));
        let mut meta = original.clone();
        meta.series_bitmap.insert(SeriesId(3));
        assert!(get(&meta).is_err());

        let mut rows: Vec<_> = meta.series_time_bounds.iter().collect();
        rows[1].series_id = SeriesId(3);
        meta.series_time_bounds = rows.into();
        meta.series_bitmap = Default::default();
        meta.series_bitmap.insert(SeriesId(1));
        meta.series_bitmap.insert(SeriesId(3));
        meta.series_bitmap
            .share_index(&meta.series_time_bounds)
            .unwrap();
        assert!(get(&meta).is_err());

        let mut wrong = original.clone();
        let mut rows: Vec<_> = wrong.series_time_bounds.iter().collect();
        rows[0].time_range.max_ts += 1;
        wrong.series_time_bounds = rows.into();
        assert!(get(&wrong).is_err());
        wrong
            .series_bitmap
            .share_index(&wrong.series_time_bounds)
            .unwrap();
        assert!(get(&wrong).is_err());
        let mut layout = original.clone();
        layout.hash_shard = (0, 1);
        assert!(get(&layout).is_err());
        assert!(Arc::ptr_eq(&pages, &get(&original).unwrap().0));
        assert_eq!((cache.stats().hits, cache.stats().misses), (2, 6));
    }

    #[test]
    fn detached_reader_hits_until_either_index_changes() {
        let fs = CrashFs::new();
        fs.mkdir(Path::new("/p")).unwrap();
        let original = part(&fs, 1, 2, 1);
        let mut meta = L1PartReader::open(open(&fs, &original))
            .unwrap()
            .meta()
            .clone();
        assert!(!meta.series_bitmap.shares_index(&meta.series_time_bounds));
        let cache = PartPagesCache::new(1 << 20);
        let get = |meta: &SingleScopePartMeta| cache.l1(meta, open(&fs, &original));
        let pages = get(&meta).unwrap().0;
        assert!(Arc::ptr_eq(&pages, &get(&meta.clone()).unwrap().0));
        let mut wrong = meta.clone();
        let mut rows: Vec<_> = wrong.series_time_bounds.iter().collect();
        rows[0].time_range.max_ts += 1;
        wrong.series_time_bounds = rows.into();
        assert!(get(&wrong).is_err());
        drop(wrong);
        // Even a sole Arc owner must detach from the cache's weak identity.
        meta.series_bitmap.insert(SeriesId(3));
        assert!(get(&meta).is_err());
        assert_eq!((cache.stats().hits, cache.stats().misses), (1, 3));
    }

    #[test]
    fn posting_cursor_matches_binary_search_across_repeats_gaps_and_page_boundaries() {
        let ids = (1..=8192).map(SeriesId).collect::<Vec<_>>();
        let sparse = ids.iter().step_by(137).copied().collect::<Vec<_>>();
        for posting in [None, Some(&ids[..]), Some(&sparse[..]), Some(&ids[0..0])] {
            for first in [1, 137, 4095, 8192, 9000] {
                let mut keep = keep_listed(posting, SeriesId(first));
                for raw in (first..first + 250).chain([first + 4096, first + 9000]) {
                    let id = SeriesId(raw);
                    let expected = posting.is_none_or(|ids| ids.binary_search(&id).is_ok());
                    assert_eq!(keep(id), expected);
                    assert_eq!(keep(id), expected);
                }
            }
        }
    }

    #[test]
    fn concurrent_scans_share_only_one_eighth_of_the_page_budget() {
        let cache = Arc::new(PartPagesCache::new(512 << 10));
        let mut first = cache.lookups();
        assert!(first.resize(64 << 10));
        let other = Arc::clone(&cache);
        let mut second = std::thread::spawn(move || {
            let mut scan = other.lookups();
            assert!(!scan.resize(512));
            scan
        })
        .join()
        .unwrap();
        assert_eq!(cache.stats().lookup_bytes, 64 << 10);
        assert_eq!(cache.stats().lookup_misses, 1);
        assert!(first.resize(1024));
        assert!(second.resize(63 << 10));
        assert!(!second.resize(64 << 10));
        drop(first);
        assert_eq!(cache.stats().bytes, 63 << 10);
        assert!(second.resize(64 << 10));
        drop(second);
        assert_eq!(cache.stats().bytes, 0);
        assert_eq!(cache.stats().lookup_misses, 2);
        let big = Arc::new(PartPagesCache::new(128 << 20));
        let mut at_cap = big.lookups();
        assert!(at_cap.resize(8 << 20));
        assert!(!at_cap.resize((8 << 20) + 1));
    }

    #[test]
    fn a_lookup_evicts_the_cache_reference_but_preserves_pinned_pages() {
        let fs = CrashFs::new();
        fs.mkdir(Path::new("/p")).unwrap();
        let meta = part(&fs, 1, 1, 1);
        let get = |cache: &PartPagesCache| cache.l1(&meta, open(&fs, &meta)).unwrap().0;
        let bytes = get(&PartPagesCache::new(0)).heap_bytes();
        let cache = Arc::new(PartPagesCache::new(bytes));
        let pinned = get(&cache);
        assert_eq!(cache.stats().bytes, bytes);
        let mut lookup = cache.lookups();
        assert!(lookup.resize(1));
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().bytes, 1);
        let fresh = get(&cache);
        assert!(!Arc::ptr_eq(&pinned, &fresh));
        assert_eq!(pinned.pages(), fresh.pages());
        assert_eq!(cache.stats().bytes, 1);
        drop(lookup);
        assert_eq!(cache.stats().bytes, 0);
        drop(get(&cache));
        assert_eq!(cache.stats().bytes, bytes);
        assert_eq!(cache.stats().entries, 1);
    }

    #[test]
    fn cache_charges_weak_allocations_on_admission_and_after_owner_drop() {
        let fs = CrashFs::new();
        fs.mkdir(Path::new("/p")).unwrap();
        let shared = part(&fs, 1, 1, 1);
        let detached = L1PartReader::open(open(&fs, &shared))
            .unwrap()
            .meta()
            .clone();
        let check = |meta: SingleScopePartMeta| {
            let get = |cache: &PartPagesCache| cache.l1(&meta, open(&fs, &meta)).unwrap().0;
            let probe = get(&PartPagesCache::new(0));
            let inline =
                size_of::<PartPages>() + probe.pages.capacity() * size_of::<PageIndexEntry>();
            let charge = probe.heap_bytes();
            assert!(charge > inline);
            drop(probe);

            let small = PartPagesCache::new(charge - 1);
            drop(get(&small));
            assert_eq!(small.stats().entries, 0);
            let exact = PartPagesCache::new(charge);
            drop(get(&exact));
            drop(get(&exact));
            assert_eq!(exact.stats().hits, 1);
            drop(meta);
            assert_eq!(exact.stats().bytes, charge);
            exact.retain_parts(|_| false);
            assert_eq!(exact.stats().bytes, 0);
            charge
        };
        // One SID has no packed payload but still owns a bounds allocation.
        assert!(check(detached) > check(shared));
    }

    #[test]
    fn warm_l0_rechecks_the_section_and_never_hits_an_l1_with_the_same_key() {
        let fs = CrashFs::new();
        fs.mkdir(Path::new("/p")).unwrap();
        let scope = ScopeId(1);
        let path = Path::new("/p/l0");
        let meta = write_l0_part_file(
            &fs,
            path,
            1,
            TabletId(1),
            BTreeMap::from([(scope, samples(2, 1))]),
            1,
        )
        .unwrap();
        let cache = PartPagesCache::new(1 << 20);
        let get = |meta: &L0PartMeta| cache.l0(meta, scope, fs.open(path, Open::READ).unwrap());
        let pages = get(&meta).unwrap().0;
        assert!(Arc::ptr_eq(&pages, &get(&meta.clone()).unwrap().0));
        let mut wrong = meta.clone();
        wrong.sections[0].page_offset += 1;
        assert!(get(&wrong).is_err());
        let mut wrong = meta.clone();
        let section = &mut wrong.sections[0];
        let mut rows: Vec<_> = section.series_time_bounds.iter().collect();
        rows[0].time_range.max_ts += 1;
        section.series_time_bounds = rows.into();
        section
            .series_bitmap
            .share_index(&section.series_time_bounds)
            .unwrap();
        assert!(get(&wrong).is_err());

        let mut l1 = part(&fs, 1, 2, 1);
        l1.series_bitmap = meta.sections[0].series_bitmap.clone();
        l1.series_time_bounds = meta.sections[0].series_time_bounds.clone();
        let other = cache.l1(&l1, open(&fs, &l1)).unwrap().0;
        assert!(matches!(other.location, Location::L1 { .. }));
        assert!(!Arc::ptr_eq(&pages, &other));
        assert_eq!((cache.stats().hits, cache.stats().misses), (1, 4));
    }

    #[test]
    fn hits_evict_by_recency_and_reload_on_a_changed_stamp() {
        let fs = CrashFs::new();
        fs.mkdir(Path::new("/p")).unwrap();
        let parts: Vec<_> = (1..=3).map(|id| part(&fs, id, 5000, 1)).collect();
        let one = PartPagesCache::new(usize::MAX)
            .l1(&parts[0], open(&fs, &parts[0]))
            .unwrap()
            .0
            .heap_bytes();
        let cache = PartPagesCache::new(one * 2 + one / 2);
        let get = |meta: &SingleScopePartMeta| {
            let (pages, file) = cache.l1(meta, open(&fs, meta)).unwrap();
            let page = pages.pages()[0];
            let mut rows = Vec::new();
            let mut buffers = PageBuffers::default();
            pages
                .read_rows(&file, &page, &mut buffers, |_| true, &mut rows)
                .unwrap();
            assert_eq!(rows.len() as u32, page.sample_count);
            let second = rows[1].series_id;
            let mut one = Vec::new();
            let ids = [second];
            pages
                .read_rows(
                    &file,
                    &page,
                    &mut buffers,
                    keep_listed(Some(&ids), page.first_sid),
                    &mut one,
                )
                .unwrap();
            assert!(one.len() == 1 && one[0].series_id == second);
        };
        get(&parts[0]);
        get(&parts[1]);
        get(&parts[0]);
        get(&parts[2]);
        get(&parts[0]);
        let stats = cache.stats();
        assert_eq!((stats.entries, stats.hits, stats.misses), (2, 2, 3));
        get(&parts[1]);
        assert_eq!(
            cache.stats().misses,
            4,
            "the least recently used part was evicted"
        );
        assert!(cache.stats().bytes <= cache.stats().budget);

        // The same part ID with other contents is a miss, never a stale hit.
        let reused = part(&fs, 1, 4000, 2);
        let (pages, _) = cache.l1(&reused, open(&fs, &reused)).unwrap();
        let rows: u32 = pages.pages().iter().map(|page| page.sample_count).sum();
        assert_eq!(rows, 4000);
        assert_eq!(cache.stats().misses, 5);

        // Metadata that disagrees with the file fails closed.
        let mut wrong = parts[2].clone();
        let mut bounds: Vec<_> = wrong.series_time_bounds.iter().collect();
        bounds[0].time_range.max_ts += 1;
        wrong.series_time_bounds = bounds.into();
        cache.retain_parts(|id| id != 3);
        assert!(cache.l1(&wrong, open(&fs, &parts[2])).is_err());
        assert!(cache.stats().entries <= 2);
    }
}

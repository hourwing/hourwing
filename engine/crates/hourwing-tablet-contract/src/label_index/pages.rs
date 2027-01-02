// SPDX-License-Identifier: Apache-2.0
//! Optional, process-local pages for sealed label generations. A page is
//! written once from a pinned source (and optionally merged with older page
//! runs to bound total run count). Nothing here participates in recovery.
//!
//! Each image starts with a `SeriesId` array (`u64` per ordinal) followed by
//! columns sorted by `(scope, name, compact)`. Each column stores sorted
//! `(value hash, cumulative end)` pairs followed by packed `u16` (for runs up
//! to 65,536 series) or `u32` (for merged multi-generation runs) ascending
//! ordinals. Collisions widen the candidate set. We never use a fingerprint
//! to exclude an ID. The directory still checks the original labels.

use super::*;
use crate::parts::SlotLocalBounds;
use crate::series::FingerprintFilter;
use hourwing_faultfs::{PageFile, PageKind, PageWriter, SharedPageBatch};
use std::cell::OnceCell;
use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize};

const KEY: usize = 12;
const ID: usize = 8;
const ARC_HEADER: usize = 2 * size_of::<usize>();
const CHUNK: usize = 32 << 10;
const READ_WINDOW: usize = 4 << 10;
/// Upper bound on paged label images per tablet; bounds both descriptor heap
/// and per-query old-generation probes regardless of retained history depth.
pub const MAX_LABEL_RUNS: usize = 6;
const _: () = assert!(GENERATION_ROWS <= u16::MAX as usize + 1);

static LABEL_PAGE_PROBES: AtomicU64 = AtomicU64::new(0);
static LABEL_PAGE_SKIPPED: AtomicU64 = AtomicU64::new(0);
static LABEL_PAGE_FAULTS: AtomicU64 = AtomicU64::new(0);

static BUILD_ACTIVE: AtomicU64 = AtomicU64::new(0);
static BUILD_PEAK: AtomicU64 = AtomicU64::new(0);
static BUILD_STARTED: AtomicU64 = AtomicU64::new(0);
static BUILD_PUBLISHED: AtomicU64 = AtomicU64::new(0);
static BUILD_STALE: AtomicU64 = AtomicU64::new(0);
static BUILD_FAILED: AtomicU64 = AtomicU64::new(0);
static BUILD_SOURCE_ROWS: AtomicU64 = AtomicU64::new(0);
static BUILD_MERGED_OLD_ROWS: AtomicU64 = AtomicU64::new(0);
static BUILD_TOTAL_INPUT_ROWS: AtomicU64 = AtomicU64::new(0);
static BUILD_MAX_SINGLE_INPUT_ROWS: AtomicU64 = AtomicU64::new(0);
static BUILD_SCRATCH_CHARGE_BYTES: AtomicU64 = AtomicU64::new(0);
static BUILD_PEAK_SCRATCH_CHARGE_BYTES: AtomicU64 = AtomicU64::new(0);
static BUILD_IMAGE_CHARGE_BYTES: AtomicU64 = AtomicU64::new(0);
static BUILD_OUTPUT_PAGE_BYTES: AtomicU64 = AtomicU64::new(0);
static BUILD_MERGED_RUNS: AtomicU64 = AtomicU64::new(0);
static BUILD_WAIT_AGE_MS_SUM: AtomicU64 = AtomicU64::new(0);
static BUILD_WAIT_AGE_MS_MAX: AtomicU64 = AtomicU64::new(0);

/// Process-wide counters for label-index page builds and multi-generation merges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LabelPageBuildStats {
    pub active_builders: u64,
    pub peak_builders: u64,
    pub builds_started: u64,
    pub builds_published: u64,
    pub builds_stale: u64,
    pub builds_failed: u64,
    pub source_rows_total: u64,
    pub merged_old_rows_total: u64,
    pub total_input_rows_total: u64,
    pub max_single_input_rows: u64,
    pub scratch_charge_bytes_total: u64,
    pub peak_scratch_charge_bytes: u64,
    pub image_charge_bytes_total: u64,
    pub output_page_bytes_total: u64,
    pub merged_runs_total: u64,
    pub wait_age_ms_sum: u64,
    pub wait_age_ms_max: u64,
}

pub fn label_page_build_stats() -> LabelPageBuildStats {
    LabelPageBuildStats {
        active_builders: BUILD_ACTIVE.load(Ordering::Relaxed),
        peak_builders: BUILD_PEAK.load(Ordering::Relaxed),
        builds_started: BUILD_STARTED.load(Ordering::Relaxed),
        builds_published: BUILD_PUBLISHED.load(Ordering::Relaxed),
        builds_stale: BUILD_STALE.load(Ordering::Relaxed),
        builds_failed: BUILD_FAILED.load(Ordering::Relaxed),
        source_rows_total: BUILD_SOURCE_ROWS.load(Ordering::Relaxed),
        merged_old_rows_total: BUILD_MERGED_OLD_ROWS.load(Ordering::Relaxed),
        total_input_rows_total: BUILD_TOTAL_INPUT_ROWS.load(Ordering::Relaxed),
        max_single_input_rows: BUILD_MAX_SINGLE_INPUT_ROWS.load(Ordering::Relaxed),
        scratch_charge_bytes_total: BUILD_SCRATCH_CHARGE_BYTES.load(Ordering::Relaxed),
        peak_scratch_charge_bytes: BUILD_PEAK_SCRATCH_CHARGE_BYTES.load(Ordering::Relaxed),
        image_charge_bytes_total: BUILD_IMAGE_CHARGE_BYTES.load(Ordering::Relaxed),
        output_page_bytes_total: BUILD_OUTPUT_PAGE_BYTES.load(Ordering::Relaxed),
        merged_runs_total: BUILD_MERGED_RUNS.load(Ordering::Relaxed),
        wait_age_ms_sum: BUILD_WAIT_AGE_MS_SUM.load(Ordering::Relaxed),
        wait_age_ms_max: BUILD_WAIT_AGE_MS_MAX.load(Ordering::Relaxed),
    }
}

struct BuildStatsGuard {
    settled: bool,
}

impl BuildStatsGuard {
    fn enter(sealed_at: Option<std::time::Instant>) -> Self {
        let active = BUILD_ACTIVE.fetch_add(1, Ordering::Relaxed) + 1;
        BUILD_PEAK.fetch_max(active, Ordering::Relaxed);
        BUILD_STARTED.fetch_add(1, Ordering::Relaxed);
        if let Some(at) = sealed_at {
            let wait_ms = u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX);
            BUILD_WAIT_AGE_MS_SUM.fetch_add(wait_ms, Ordering::Relaxed);
            BUILD_WAIT_AGE_MS_MAX.fetch_max(wait_ms, Ordering::Relaxed);
        }
        Self { settled: false }
    }

    fn record_plan(
        &self,
        source_rows: usize,
        merged_old_rows: usize,
        merged_runs: usize,
        scratch_bytes: usize,
    ) {
        let src = source_rows as u64;
        let old = merged_old_rows as u64;
        let total = src.saturating_add(old);
        let scratch = scratch_bytes as u64;
        BUILD_SOURCE_ROWS.fetch_add(src, Ordering::Relaxed);
        BUILD_MERGED_OLD_ROWS.fetch_add(old, Ordering::Relaxed);
        BUILD_TOTAL_INPUT_ROWS.fetch_add(total, Ordering::Relaxed);
        BUILD_MAX_SINGLE_INPUT_ROWS.fetch_max(total, Ordering::Relaxed);
        BUILD_MERGED_RUNS.fetch_add(merged_runs as u64, Ordering::Relaxed);
        BUILD_SCRATCH_CHARGE_BYTES.fetch_add(scratch, Ordering::Relaxed);
        BUILD_PEAK_SCRATCH_CHARGE_BYTES.fetch_max(scratch, Ordering::Relaxed);
    }

    fn mark_published(&mut self, image_charge_bytes: u64, output_page_bytes: u64) {
        self.settled = true;
        BUILD_PUBLISHED.fetch_add(1, Ordering::Relaxed);
        BUILD_IMAGE_CHARGE_BYTES.fetch_add(image_charge_bytes, Ordering::Relaxed);
        BUILD_OUTPUT_PAGE_BYTES.fetch_add(output_page_bytes, Ordering::Relaxed);
    }

    fn mark_stale(&mut self) {
        self.settled = true;
        BUILD_STALE.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for BuildStatsGuard {
    fn drop(&mut self) {
        BUILD_ACTIVE.fetch_sub(1, Ordering::Relaxed);
        if !self.settled {
            BUILD_FAILED.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Process-wide counters for paged label-index lookups.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LabelPageQueryStats {
    /// Sealed page images actually probed after `SlotLocalBounds` pruning.
    pub probes: u64,
    /// Sealed page images skipped in O(1) via disjoint `SlotLocalBounds`.
    pub skipped_by_bounds: u64,
    /// Page-file opens/reads after passing a run's `FingerprintFilter`.
    pub faults: u64,
}

pub fn label_page_query_stats() -> LabelPageQueryStats {
    LabelPageQueryStats {
        probes: LABEL_PAGE_PROBES.load(Ordering::Relaxed),
        skipped_by_bounds: LABEL_PAGE_SKIPPED.load(Ordering::Relaxed),
        faults: LABEL_PAGE_FAULTS.load(Ordering::Relaxed),
    }
}

pub struct LabelPagePlan {
    index: Arc<LabelIndex>,
    source: Arc<IndexState>,
    previous: Option<Arc<Pages>>,
}

/// Readers pin the whole list in O(1) while holding the index read lock.
pub(super) struct Pages {
    images: Vec<Arc<Image>>,
    trim_next: AtomicUsize,
    stats: LabelIndexStats,
    _charge: IndexCharge,
}

struct Image {
    file: PageFile,
    columns: Vec<Column>,
    hasher: foldhash::fast::RandomState,
    filter: FingerprintFilter,
    filter_bytes: usize,
    slot_bounds: SlotLocalBounds,
    series_count: usize,
    ordinal_width: u8,
    stats: LabelIndexStats,
    _charge: IndexCharge,
}

impl Image {
    fn find_column(&self, scope: ScopeId, name: &[u8], compact: bool) -> Option<&Column> {
        self.columns
            .binary_search_by(|c| (c.scope, &*c.name, c.compact).cmp(&(scope, name, compact)))
            .ok()
            .map(|pos| &self.columns[pos])
    }
}

struct Column {
    scope: ScopeId,
    name: Box<[u8]>,
    compact: bool,
    start: usize,
    keys: usize,
}

impl LabelIndex {
    pub(crate) fn page_plan(self: &Arc<Self>) -> Option<LabelPagePlan> {
        self.cache.as_ref()?;
        let state = self.state.try_read().ok()?;
        Some(LabelPagePlan {
            index: self.clone(),
            source: state.sealed.first()?.clone(),
            previous: state.pages.clone(),
        })
    }

    pub(crate) fn page_to_trim(&self) -> Option<PageFile> {
        let pages = self.state.try_read().ok()?.pages.clone()?;
        let at = pages.trim_next.fetch_add(1, Ordering::Relaxed) % pages.images.len();
        let file = &pages.images[at].file;
        (file.try_is_touched() == Some(true)).then(|| file.clone())
    }

    pub(crate) fn pages_to_trim_matching(
        &self,
        min_idle: Option<std::time::Duration>,
        all_images: bool,
        out: &mut Vec<PageFile>,
    ) {
        let Some(pages) = self.state.try_read().ok().and_then(|s| s.pages.clone()) else {
            return;
        };
        if pages.images.is_empty() {
            return;
        }
        let eligible = |file: &PageFile| {
            file.try_is_touched() == Some(true)
                && min_idle.is_none_or(|idle| file.is_idle_for(idle))
        };
        if all_images {
            for img in &pages.images {
                if eligible(&img.file) {
                    out.push(img.file.clone());
                }
            }
        } else {
            let at = pages.trim_next.fetch_add(1, Ordering::Relaxed) % pages.images.len();
            let file = &pages.images[at].file;
            if eligible(file) {
                out.push(file.clone());
            }
        }
    }
}

fn reserve(cache: &Arc<LabelCache>, bytes: usize) -> io::Result<IndexCharge> {
    let mut charge = IndexCharge::empty(cache.clone());
    charge
        .resize(bytes, bytes)
        .then_some(charge)
        .ok_or_else(|| io::Error::other("insufficient shared label budget for paging"))
}

/// Keep the rightmost recent paged generations isolated from historical cold
/// archives (together with the newly sealed `source`, preserving 3 isolated
/// recent paged generations plus the active heap generation).
const RESERVED_RECENT_RUNS: usize = 2;

/// Plan a cold-only merge range `(start, end)` within the oldest runs
/// `old_images[..old_images.len() - RESERVED_RECENT_RUNS]` when `old_images`
/// has reached `MAX_LABEL_RUNS`. Never merges `source` or the rightmost recent
/// runs with historical cold archives.
fn plan_cold_merge(old_images: &[Arc<Image>]) -> Option<(usize, usize)> {
    if old_images.len() < MAX_LABEL_RUNS {
        return None;
    }
    let cold_end = old_images.len().saturating_sub(RESERVED_RECENT_RUNS);
    if cold_end < 2 {
        return None;
    }
    let cold = &old_images[..cold_end];
    let mut best: Option<(usize, usize)> = None;
    for i in 0..(cold_end - 1) {
        let Some(sum) = cold[i].series_count.checked_add(cold[i + 1].series_count) else {
            continue;
        };
        if u32::try_from(sum).is_err() {
            continue;
        }
        // Strict `<` breaks ties toward the leftmost (oldest) cold pair.
        if best.is_none_or(|(_, best_sum)| sum < best_sum) {
            best = Some((i, sum));
        }
    }
    let (best_i, mut combined) = best?;
    let mut start = best_i;
    let mut end = best_i + 2;
    // When all 4 oldest cold runs are uniformly small (initial 6-run boundary),
    // collapse the full cold prefix into one 4x archive so run count drops cleanly.
    if best_i == 0
        && cold_end == 4
        && cold[2].series_count <= cold[0].series_count
        && cold[3].series_count <= cold[0].series_count
    {
        if let Some(full) = combined
            .checked_add(cold[2].series_count)
            .and_then(|s| s.checked_add(cold[3].series_count))
            .filter(|&s| u32::try_from(s).is_ok())
        {
            end = 4;
            combined = full;
        }
    }
    // Cascade left into adjacent older archives while keeping geometric tier ratios
    // bounded (amortized O(log N) write amplification).
    while start > 0 {
        let prev = cold[start - 1].series_count;
        if prev > combined.saturating_mul(2) {
            break;
        }
        let Some(next_sum) = combined.checked_add(prev) else {
            break;
        };
        if u32::try_from(next_sum).is_err() {
            break;
        }
        combined = next_sum;
        start -= 1;
    }
    Some((start, end))
}

/// Sliding buffered reader over a `Column`'s sorted `(hash: u64, cum_end: u32)` table
/// using positional `PageFile::copy_at` reads so merges avoid faulting entire mappings.
struct ImageKeyCursor<'a> {
    file: &'a PageFile,
    table_start: usize,
    keys: usize,
    idx: usize,
    prev_end: u32,
    buf: [u8; READ_WINDOW],
    buf_base_idx: usize,
    buf_len_keys: usize,
    current: Option<(u64, u32, u32)>, // (hash, ord_start, ord_count)
}

impl<'a> ImageKeyCursor<'a> {
    const KEYS_PER_BUF: usize = READ_WINDOW / KEY;

    fn new(file: &'a PageFile, col: &Column) -> Self {
        let mut cursor = Self {
            file,
            table_start: col.start,
            keys: col.keys,
            idx: 0,
            prev_end: 0,
            buf: [0u8; READ_WINDOW],
            buf_base_idx: 0,
            buf_len_keys: 0,
            current: None,
        };
        cursor.advance();
        cursor
    }

    fn reset(&mut self) {
        self.idx = 0;
        self.prev_end = 0;
        self.buf_base_idx = 0;
        self.buf_len_keys = 0;
        self.current = None;
        self.advance();
    }

    fn peek(&self) -> Option<(u64, u32, u32)> {
        self.current
    }

    fn advance(&mut self) {
        if self.idx >= self.keys {
            self.current = None;
            return;
        }
        if self.idx < self.buf_base_idx || self.idx >= self.buf_base_idx + self.buf_len_keys {
            let take = (self.keys - self.idx).min(Self::KEYS_PER_BUF);
            let offset = self.table_start + self.idx * KEY;
            self.file.copy_at(offset, &mut self.buf[..take * KEY]);
            self.buf_base_idx = self.idx;
            self.buf_len_keys = take;
        }
        let pos = (self.idx - self.buf_base_idx) * KEY;
        let hash = u64::from_le_bytes(
            self.buf[pos..pos + 8]
                .try_into()
                .expect("eight-byte value hash"),
        );
        let end = u32::from_le_bytes(
            self.buf[pos + 8..pos + 12]
                .try_into()
                .expect("four-byte posting end"),
        );
        let start = self.prev_end;
        let count = end.saturating_sub(start);
        self.prev_end = end;
        self.idx += 1;
        self.current = Some((hash, start, count));
    }
}

struct MergeImageInput<'a> {
    file: &'a PageFile,
    ord_table_start: usize,
    ord_width: usize,
    base_ordinal: u32,
    cursor: ImageKeyCursor<'a>,
}

fn write_ordinal(
    writer: &mut PageWriter,
    buffer: &mut Vec<u8>,
    ord: u32,
    width: u8,
) -> io::Result<()> {
    if width == 2 {
        buffer.extend_from_slice(&(ord as u16).to_le_bytes());
    } else {
        buffer.extend_from_slice(&ord.to_le_bytes());
    }
    flush_full(writer, buffer)
}

fn copy_image_ordinals(
    input: &MergeImageInput<'_>,
    ord_start: u32,
    ord_count: u32,
    out_width: u8,
    writer: &mut PageWriter,
    buffer: &mut Vec<u8>,
    scratch: &mut [u8; READ_WINDOW],
) -> io::Result<()> {
    let mut done = 0usize;
    let total = ord_count as usize;
    let in_w = input.ord_width;
    let max_ords = READ_WINDOW / in_w;
    while done < total {
        let take = (total - done).min(max_ords);
        let byte_off = input.ord_table_start + (ord_start as usize + done) * in_w;
        input.file.copy_at(byte_off, &mut scratch[..take * in_w]);
        for chunk in scratch[..take * in_w].chunks_exact(in_w) {
            let local = if in_w == 2 {
                u32::from(u16::from_le_bytes(
                    chunk.try_into().expect("two-byte ordinal"),
                ))
            } else {
                u32::from_le_bytes(chunk.try_into().expect("four-byte ordinal"))
            };
            write_ordinal(writer, buffer, input.base_ordinal + local, out_width)?;
        }
        done += take;
    }
    Ok(())
}

/// Lock-free scheduling cost estimate for one [`LabelPagePlan`], including both
/// the new sealed source and any older paged runs that will be merged with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LabelPlanCost {
    pub source_rows: usize,
    pub merged_old_rows: usize,
    pub total_input_rows: usize,
    pub merged_runs: usize,
    pub estimated_transient_bytes: usize,
    pub estimated_output_bytes: usize,
    pub wait_age_ms: u64,
}

/// Serialized label page waiting for its backing `PageFile` handle (standalone
/// or shared batch subrange) before atomic dual-precondition installation.
pub struct PreparedLabelPage {
    index: Arc<LabelIndex>,
    source: Arc<IndexState>,
    consumes_source: bool,
    previous: Option<Arc<Pages>>,
    kept_prefix: Vec<Arc<Image>>,
    kept_suffix: Vec<Arc<Image>>,
    columns: Vec<Column>,
    hasher: foldhash::fast::RandomState,
    filter: FingerprintFilter,
    filter_bytes: usize,
    slot_bounds: SlotLocalBounds,
    total_series: usize,
    ordinal_width: u8,
    physical_postings: u64,
    total_entries: u64,
    page_bytes: u64,
    image_charge: IndexCharge,
    list_charge: IndexCharge,
    build_guard: BuildStatsGuard,
}

impl PreparedLabelPage {
    /// Install this prepared page if BOTH the original `Pages` generation and
    /// the head sealed `IndexState` still match by `Arc::ptr_eq`.
    pub fn install(mut self, file: PageFile) -> bool {
        let image_charge_bytes = self.image_charge.bytes as u64;
        let img_stats = LabelIndexStats {
            series: self.total_series as u64,
            postings: self.physical_postings,
            entries: self.total_entries,
            heap_bytes: image_charge_bytes,
            meta_heap_bytes: image_charge_bytes,
            paged_series: self.total_series as u64,
            page_bytes: self.page_bytes,
            paged_images: 1,
            ..LabelIndexStats::default()
        };
        let image = Arc::new(Image {
            file,
            columns: self.columns,
            hasher: self.hasher,
            filter: self.filter,
            filter_bytes: self.filter_bytes,
            slot_bounds: self.slot_bounds,
            series_count: self.total_series,
            ordinal_width: self.ordinal_width,
            stats: img_stats,
            _charge: self.image_charge,
        });

        let mut images = Vec::with_capacity(self.kept_prefix.len() + 1 + self.kept_suffix.len());
        images.extend(self.kept_prefix);
        images.push(image);
        images.extend(self.kept_suffix);

        let mut stats = LabelIndexStats::default();
        for img in &images {
            stats += img.stats;
        }
        stats.heap_bytes += self.list_charge.bytes as u64;
        stats.meta_heap_bytes += self.list_charge.bytes as u64;

        let next = Arc::new(Pages {
            images,
            trim_next: AtomicUsize::new(0),
            stats,
            _charge: self.list_charge,
        });
        let Ok(mut state) = self.index.state.write() else {
            self.build_guard.mark_stale();
            return false;
        };
        let same_pages = match (&state.pages, &self.previous) {
            (Some(cur), Some(prev)) => Arc::ptr_eq(cur, prev),
            (None, None) => true,
            _ => false,
        };
        if !same_pages
            || !state
                .sealed
                .first()
                .is_some_and(|first| Arc::ptr_eq(first, &self.source))
        {
            self.build_guard.mark_stale();
            return false;
        }
        state.pages = Some(next);
        if self.consumes_source {
            state.sealed.remove(0);
            state.next_compaction = state.next_compaction.saturating_sub(1);
        }
        self.build_guard
            .mark_published(image_charge_bytes, self.page_bytes);
        true
    }

    /// Install and capture the next sealed generation if installation succeeded.
    pub fn install_and_next(self, file: PageFile) -> Option<LabelPagePlan> {
        let index = self.index.clone();
        if self.install(file) {
            index.page_plan()
        } else {
            None
        }
    }
}

impl LabelPagePlan {
    /// Rows in the immutable source, independent of concurrent inserts.
    pub fn series_count(&self) -> usize {
        self.source.series.len()
    }

    /// Lock-free scheduling cost estimate covering either a cold-only merge
    /// (`plan_cold_merge`) or a fresh isolated source publication, plus
    /// transient builder heap bytes.
    pub fn cost(&self) -> LabelPlanCost {
        let source = &self.source;
        let old_images = self
            .previous
            .as_deref()
            .map_or(&[][..], |p| p.images.as_slice());
        let cold_merge = plan_cold_merge(old_images);
        let (kept_prefix, merged, kept_suffix, consumes_source) = match cold_merge {
            Some((start, end)) => (
                &old_images[..start],
                &old_images[start..end],
                &old_images[end..],
                false,
            ),
            None => (old_images, &[][..], &[][..], true),
        };
        let source_rows = if consumes_source {
            source.series.len()
        } else {
            0
        };
        let merged_old_rows = merged
            .iter()
            .fold(0usize, |acc, img| acc + img.series_count);
        let total_input_rows = source_rows.saturating_add(merged_old_rows);
        let ord_w = if total_input_rows <= u16::MAX as usize + 1 {
            2usize
        } else {
            4usize
        };
        let total_entries: u64 = merged.iter().map(|img| img.stats.entries).fold(
            if consumes_source { source.entries } else { 0 },
            u64::saturating_add,
        );
        let max_postings: u64 = merged.iter().map(|img| img.stats.postings).fold(
            if consumes_source { source.postings } else { 0 },
            u64::saturating_add,
        );
        let largest_source = if consumes_source {
            source
                .scopes
                .values()
                .flat_map(|idx| idx.names.iter())
                .map(|(_, values)| match values {
                    LabelValues::Exact(dict) => dict.postings.len(),
                    LabelValues::Compact(table) => table.len(),
                })
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        let max_filter_budget = self
            .index
            .cache
            .as_ref()
            .map_or(0, |c| (c.stats().budget / 32).min(1 << 20));
        let kept_len = kept_prefix.len() + kept_suffix.len();
        let kept_filter: usize = kept_prefix
            .iter()
            .chain(kept_suffix.iter())
            .map(|img| img.filter_bytes)
            .sum();
        let remaining_filter = max_filter_budget.saturating_sub(kept_filter);
        let slots_left = MAX_LABEL_RUNS.saturating_sub(kept_len).max(1);
        let run_filter_cap = if slots_left == 1 {
            remaining_filter
        } else {
            remaining_filter / slots_left
        };
        let desired_filter = (max_postings as usize).div_ceil(4);
        let filter_bytes = desired_filter.min(run_filter_cap / 8) * 8;
        let merge_scratch = merged.len() * (2 * READ_WINDOW + 1024);
        let scratch_bytes = largest_source
            .saturating_mul(size_of::<(u64, u32)>())
            .saturating_add(filter_bytes.saturating_mul(2))
            .saturating_add(64 << 10)
            .saturating_add(CHUNK)
            .saturating_add(merge_scratch);
        let estimated_output_bytes = total_input_rows
            .saturating_mul(ID)
            .saturating_add((max_postings as usize).saturating_mul(KEY))
            .saturating_add((total_entries as usize).saturating_mul(ord_w));
        let wait_age_ms = source.sealed_at.map_or(0, |at| {
            u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX)
        });
        LabelPlanCost {
            source_rows,
            merged_old_rows,
            total_input_rows,
            merged_runs: merged.len(),
            estimated_transient_bytes: scratch_bytes,
            estimated_output_bytes,
            wait_age_ms,
        }
    }

    /// A busy tablet may accumulate several small generations between visits.
    /// Only capture the next source after the current one wins publication.
    pub fn publish_and_next(self, writer: PageWriter) -> io::Result<Option<Self>> {
        let index = self.index.clone();
        if self.publish(writer)? {
            Ok(index.page_plan())
        } else {
            Ok(None)
        }
    }

    /// Write this plan into an aligned subrange of `batch` outside all locks,
    /// returning a [`PreparedLabelPage`] to install after `batch.seal()`.
    pub fn prepare_in_batch(self, batch: &mut SharedPageBatch) -> io::Result<PreparedLabelPage> {
        let start = batch.begin_subrange()?;
        let prepared = self.write_into_writer(batch.writer_mut(), start)?;
        batch.finish_subrange(start)?;
        Ok(prepared)
    }

    /// Complete all allocation, sorting and writeback outside the pool and
    /// index locks. Failure leaves the source searchable. Concurrent builders
    /// can only replace the exact sealed Arc and prior `Pages` they captured.
    pub fn publish(self, mut writer: PageWriter) -> io::Result<bool> {
        if writer.position() != 0 {
            return Err(io::Error::other(
                "label pages require an empty scratch file",
            ));
        }
        let prepared = self.write_into_writer(&mut writer, 0)?;
        let file = writer.seal_with_kind(PageKind::Label)?;
        Ok(prepared.install(file))
    }

    fn write_into_writer(
        self,
        writer: &mut PageWriter,
        base_offset: usize,
    ) -> io::Result<PreparedLabelPage> {
        let build_guard = BuildStatsGuard::enter(self.source.sealed_at);
        let cache = self.index.cache.as_ref().expect("budgeted plan");
        let source = &self.source;
        let old = self.previous.as_deref();
        let old_images = old.map_or(&[][..], |p| p.images.as_slice());

        let cold_merge = plan_cold_merge(old_images);
        let (kept_prefix, merged, kept_suffix, consumes_source) = match cold_merge {
            Some((start, end)) => (
                &old_images[..start],
                &old_images[start..end],
                &old_images[end..],
                false,
            ),
            None => (old_images, &[][..], &[][..], true),
        };

        let source_rows = if consumes_source {
            source.series.len()
        } else {
            0
        };
        let merged_old_rows = merged
            .iter()
            .fold(0usize, |acc, img| acc + img.series_count);
        let total_series = source_rows + merged_old_rows;
        let ordinal_width: u8 = if total_series <= u16::MAX as usize + 1 {
            2
        } else {
            4
        };
        let ord_w = ordinal_width as usize;

        // Build the combined SlotLocalBounds in memory before reserving charges
        // so budget exhaustion fails cleanly without writing any scratch bytes.
        let mut slot_bounds = SlotLocalBounds::new();
        for img in merged {
            slot_bounds.merge_from(&img.slot_bounds);
        }
        if consumes_source {
            slot_bounds.merge_from(&source.slot_bounds);
        }
        slot_bounds.shrink_to_fit();

        // Collect all distinct (scope, name, compact) columns and upper-bound sizes.
        let mut col_specs: BTreeSet<(ScopeId, Box<[u8]>, bool)> = BTreeSet::new();
        let mut largest_source = 0usize;
        if consumes_source {
            for (&scope, index) in &source.scopes {
                for (name, values) in &index.names {
                    let compact = matches!(values, LabelValues::Compact(_));
                    col_specs.insert((scope, name.clone(), compact));
                    largest_source = largest_source.max(match values {
                        LabelValues::Exact(dict) => dict.postings.len(),
                        LabelValues::Compact(table) => table.len(),
                    });
                }
            }
        }
        for img in merged {
            for col in &img.columns {
                col_specs.insert((col.scope, col.name.clone(), col.compact));
            }
        }

        let total_entries: u64 = merged.iter().map(|img| img.stats.entries).fold(
            if consumes_source { source.entries } else { 0 },
            u64::saturating_add,
        );
        let max_postings: u64 = merged.iter().map(|img| img.stats.postings).fold(
            if consumes_source { source.postings } else { 0 },
            u64::saturating_add,
        );

        let kept_len = kept_prefix.len() + kept_suffix.len();
        let list_count = kept_len + 1;
        let list_bytes = size_of::<Pages>() + ARC_HEADER + list_count * size_of::<Arc<Image>>();
        let list_charge = reserve(cache, list_bytes)?;

        let max_filter_budget = (cache.stats().budget / 32).min(1 << 20);
        let kept_filter: usize = kept_prefix
            .iter()
            .chain(kept_suffix.iter())
            .map(|img| img.filter_bytes)
            .sum();
        let remaining_filter = max_filter_budget.saturating_sub(kept_filter);
        let slots_left = MAX_LABEL_RUNS.saturating_sub(kept_len).max(1);
        let run_filter_cap = if slots_left == 1 {
            remaining_filter
        } else {
            remaining_filter / slots_left
        };
        let desired_filter = (max_postings as usize).div_ceil(4);
        let filter_bytes = desired_filter.min(run_filter_cap / 8) * 8;

        let ncolumns = col_specs.len();
        let mut metadata =
            size_of::<Image>() + 2 * ARC_HEADER + filter_bytes + slot_bounds.heap_bytes();
        for (_, name, _) in &col_specs {
            metadata += size_of::<Column>() + name.len();
        }
        let image_charge = reserve(cache, metadata)?;

        // Sort space for one source column, filter build copy, writer chunk, and
        // bounded per-input streaming buffers for any merged images.
        let merge_scratch = merged.len() * (2 * READ_WINDOW + 1024);
        let scratch_bytes = largest_source * size_of::<(u64, u32)>()
            + filter_bytes
            + (64 << 10)
            + CHUNK
            + merge_scratch;
        let scratch = reserve(cache, scratch_bytes)?;
        build_guard.record_plan(source_rows, merged_old_rows, merged.len(), scratch_bytes);

        let expected =
            total_series * ID + max_postings as usize * KEY + total_entries as usize * ord_w;
        writer.preflight(expected)?;

        // Phase 1: write the concatenated SeriesId table.
        let mut buffer = Vec::with_capacity(CHUNK);
        let mut base_ordinals = Vec::with_capacity(merged.len());
        let mut next_ord = 0usize;
        let mut copy_buf = [0u8; READ_WINDOW];
        for img in merged {
            base_ordinals.push(next_ord as u32);
            let total_bytes = img.series_count * ID;
            let mut off = 0usize;
            while off < total_bytes {
                let take = (total_bytes - off).min(READ_WINDOW);
                img.file.copy_at(off, &mut copy_buf[..take]);
                writer.append(&copy_buf[..take])?;
                off += take;
            }
            next_ord += img.series_count;
        }
        let source_base = next_ord as u32;
        if consumes_source {
            for ordinal in 0..source.series.len() {
                let id = source
                    .series
                    .get(ordinal)
                    .ok_or_else(|| io::Error::other("missing label ordinal"))?;
                buffer.extend_from_slice(&id.0.to_le_bytes());
                flush_full(writer, &mut buffer)?;
            }
            writer.append(&buffer)?;
            buffer.clear();
        }

        // Phase 2: write columns (fast path for single unmerged generation,
        // streaming k-way merge when folding older cold runs).
        let image_hasher = if consumes_source {
            source.hasher
        } else {
            merged[0].hasher
        };
        let mut columns = Vec::with_capacity(ncolumns);
        let mut filter = FingerprintFilter::new(max_postings as usize, filter_bytes);
        let mut physical_postings = 0u64;
        {
            let mut mark = filter.inserter();
            let mut entries: Vec<(u64, u32)> = Vec::with_capacity(largest_source);
            let mut collision_ords: Vec<u32> = Vec::new();
            for (scope, name, compact) in col_specs {
                entries.clear();
                if consumes_source {
                    let source_has = source
                        .scopes
                        .get(&scope)
                        .and_then(|idx| idx.values(&source.hasher, &name))
                        .filter(|values| matches!(values, LabelValues::Compact(_)) == compact);
                    if let Some(values) = source_has {
                        match values {
                            LabelValues::Exact(dict) => {
                                for (i, &raw) in dict.postings.iter().enumerate() {
                                    entries
                                        .push((source.hasher.hash_one(dict.value(i as u32)), raw));
                                }
                            }
                            LabelValues::Compact(table) => {
                                for &(key, raw) in table.iter() {
                                    entries.push((source.hasher.hash_one(key), raw));
                                }
                            }
                        }
                        entries.sort_unstable_by_key(|&(hash, _)| hash);
                    }
                }

                let mut img_inputs: Vec<MergeImageInput<'_>> = Vec::new();
                for (img, &base_ord) in merged.iter().zip(&base_ordinals) {
                    if let Some(col) = img.find_column(scope, &name, compact) {
                        img_inputs.push(MergeImageInput {
                            file: &img.file,
                            ord_table_start: col.start + col.keys * KEY,
                            ord_width: img.ordinal_width as usize,
                            base_ordinal: base_ord,
                            cursor: ImageKeyCursor::new(&img.file, col),
                        });
                    }
                }

                let start = writer.position() - base_offset;
                let mut col_keys = 0usize;
                let mut end = 0u32;

                if img_inputs.is_empty() {
                    // Fast single-source path: group any duplicate hashes (64-bit collisions)
                    // into one sorted ordinal range so lookups stay strictly sorted.
                    let mut i = 0;
                    while i < entries.len() {
                        let hash = entries[i].0;
                        let mut j = i + 1;
                        while j < entries.len() && entries[j].0 == hash {
                            j += 1;
                        }
                        let mut count = 0u32;
                        for &(_, raw) in &entries[i..j] {
                            count += source.posting(raw).len() as u32;
                        }
                        mark(source.hasher.hash_one((start, hash)));
                        end += count;
                        buffer.extend_from_slice(&hash.to_le_bytes());
                        buffer.extend_from_slice(&end.to_le_bytes());
                        flush_full(writer, &mut buffer)?;
                        col_keys += 1;
                        i = j;
                    }
                    writer.append(&buffer)?;
                    buffer.clear();

                    let mut i = 0;
                    while i < entries.len() {
                        let hash = entries[i].0;
                        let mut j = i + 1;
                        while j < entries.len() && entries[j].0 == hash {
                            j += 1;
                        }
                        if j - i == 1 {
                            let raw = entries[i].1;
                            let mut written = Ok(());
                            source.posting(raw).visit(|ordinal| {
                                if written.is_ok() {
                                    written = write_ordinal(
                                        &mut *writer,
                                        &mut buffer,
                                        source_base + ordinal,
                                        ordinal_width,
                                    );
                                }
                            });
                            written?;
                        } else {
                            collision_ords.clear();
                            for &(_, raw) in &entries[i..j] {
                                source
                                    .posting(raw)
                                    .visit(|ordinal| collision_ords.push(source_base + ordinal));
                            }
                            collision_ords.sort_unstable();
                            for &ord in &collision_ords {
                                write_ordinal(writer, &mut buffer, ord, ordinal_width)?;
                            }
                        }
                        i = j;
                    }
                    writer.append(&buffer)?;
                    buffer.clear();
                } else {
                    // Streaming k-way merge: Pass 1 writes merged keys table,
                    // Pass 2 streams remapped ordinals in ascending base_ordinal order.
                    let mut src_idx = 0usize;
                    loop {
                        let mut min_hash: Option<u64> = entries.get(src_idx).map(|&(h, _)| h);
                        for inp in &img_inputs {
                            if let Some((h, _, _)) = inp.cursor.peek() {
                                min_hash = Some(min_hash.map_or(h, |cur| cur.min(h)));
                            }
                        }
                        let Some(hash) = min_hash else {
                            break;
                        };
                        let mut count = 0u32;
                        for inp in &mut img_inputs {
                            while let Some((h, _, c)) = inp.cursor.peek() {
                                if h != hash {
                                    break;
                                }
                                count += c;
                                inp.cursor.advance();
                            }
                        }
                        while src_idx < entries.len() && entries[src_idx].0 == hash {
                            count += source.posting(entries[src_idx].1).len() as u32;
                            src_idx += 1;
                        }
                        mark(image_hasher.hash_one((start, hash)));
                        end += count;
                        buffer.extend_from_slice(&hash.to_le_bytes());
                        buffer.extend_from_slice(&end.to_le_bytes());
                        flush_full(writer, &mut buffer)?;
                        col_keys += 1;
                    }
                    writer.append(&buffer)?;
                    buffer.clear();

                    for inp in &mut img_inputs {
                        inp.cursor.reset();
                    }
                    let mut src_idx = 0usize;
                    loop {
                        let mut min_hash: Option<u64> = entries.get(src_idx).map(|&(h, _)| h);
                        for inp in &img_inputs {
                            if let Some((h, _, _)) = inp.cursor.peek() {
                                min_hash = Some(min_hash.map_or(h, |cur| cur.min(h)));
                            }
                        }
                        let Some(hash) = min_hash else {
                            break;
                        };
                        for inp in &mut img_inputs {
                            let first = inp.cursor.peek();
                            if first.is_some_and(|(h, _, _)| h == hash) {
                                let (_, s0, c0) = first.expect("checked");
                                inp.cursor.advance();
                                if inp.cursor.peek().is_some_and(|(h, _, _)| h == hash) {
                                    // Rare intra-image collision: sort combined ordinals.
                                    collision_ords.clear();
                                    collect_image_ordinals(
                                        inp,
                                        s0,
                                        c0,
                                        &mut copy_buf,
                                        &mut collision_ords,
                                    );
                                    while let Some((h, s, c)) = inp.cursor.peek() {
                                        if h != hash {
                                            break;
                                        }
                                        collect_image_ordinals(
                                            inp,
                                            s,
                                            c,
                                            &mut copy_buf,
                                            &mut collision_ords,
                                        );
                                        inp.cursor.advance();
                                    }
                                    collision_ords.sort_unstable();
                                    for &ord in &collision_ords {
                                        write_ordinal(writer, &mut buffer, ord, ordinal_width)?;
                                    }
                                } else {
                                    copy_image_ordinals(
                                        inp,
                                        s0,
                                        c0,
                                        ordinal_width,
                                        writer,
                                        &mut buffer,
                                        &mut copy_buf,
                                    )?;
                                }
                            }
                        }
                        let src_start = src_idx;
                        while src_idx < entries.len() && entries[src_idx].0 == hash {
                            src_idx += 1;
                        }
                        let src_runs = src_idx - src_start;
                        if src_runs == 1 {
                            let raw = entries[src_start].1;
                            let mut written = Ok(());
                            source.posting(raw).visit(|ordinal| {
                                if written.is_ok() {
                                    written = write_ordinal(
                                        &mut *writer,
                                        &mut buffer,
                                        source_base + ordinal,
                                        ordinal_width,
                                    );
                                }
                            });
                            written?;
                        } else if src_runs > 1 {
                            collision_ords.clear();
                            for &(_, raw) in &entries[src_start..src_idx] {
                                source
                                    .posting(raw)
                                    .visit(|ordinal| collision_ords.push(source_base + ordinal));
                            }
                            collision_ords.sort_unstable();
                            for &ord in &collision_ords {
                                write_ordinal(writer, &mut buffer, ord, ordinal_width)?;
                            }
                        }
                    }
                    writer.append(&buffer)?;
                    buffer.clear();
                }

                physical_postings += col_keys as u64;
                columns.push(Column {
                    scope,
                    name,
                    compact,
                    start,
                    keys: col_keys,
                });
            }
        }
        columns.sort_unstable_by(|a, b| {
            (a.scope, &*a.name, a.compact).cmp(&(b.scope, &*b.name, b.compact))
        });
        let bytes = writer.position() - base_offset;
        drop(buffer);
        drop(scratch);
        let kept_prefix_vec = kept_prefix.to_vec();
        let kept_suffix_vec = kept_suffix.to_vec();
        Ok(PreparedLabelPage {
            index: self.index,
            source: self.source,
            consumes_source,
            previous: self.previous,
            kept_prefix: kept_prefix_vec,
            kept_suffix: kept_suffix_vec,
            columns,
            hasher: image_hasher,
            filter,
            filter_bytes,
            slot_bounds,
            total_series,
            ordinal_width,
            physical_postings,
            total_entries,
            page_bytes: bytes as u64,
            image_charge,
            list_charge,
            build_guard,
        })
    }
}

fn collect_image_ordinals(
    input: &MergeImageInput<'_>,
    ord_start: u32,
    ord_count: u32,
    scratch: &mut [u8; READ_WINDOW],
    out: &mut Vec<u32>,
) {
    let mut done = 0usize;
    let total = ord_count as usize;
    let in_w = input.ord_width;
    let max_ords = READ_WINDOW / in_w;
    while done < total {
        let take = (total - done).min(max_ords);
        let byte_off = input.ord_table_start + (ord_start as usize + done) * in_w;
        input.file.copy_at(byte_off, &mut scratch[..take * in_w]);
        for chunk in scratch[..take * in_w].chunks_exact(in_w) {
            let local = if in_w == 2 {
                u32::from(u16::from_le_bytes(
                    chunk.try_into().expect("two-byte ordinal"),
                ))
            } else {
                u32::from_le_bytes(chunk.try_into().expect("four-byte ordinal"))
            };
            out.push(input.base_ordinal + local);
        }
        done += take;
    }
}

fn flush_full(writer: &mut PageWriter, buffer: &mut Vec<u8>) -> io::Result<()> {
    if buffer.len() > CHUNK - KEY {
        writer.append(buffer)?;
        buffer.clear();
    }
    Ok(())
}

/// Ascending ordinal posting(s) returned by `Image::lookup` (at most two slices
/// if a merged image holds both an exact and a compact column for one label).
#[derive(Clone, Copy)]
enum ImagePosting<'a> {
    Empty,
    One(&'a [u8]),
    Two(&'a [u8], &'a [u8]),
}

impl<'a> ImagePosting<'a> {
    #[inline]
    fn is_empty(self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    fn ord_count(self, width: usize) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(a) => a.len() / width,
            Self::Two(a, b) => (a.len() + b.len()) / width,
        }
    }

    #[inline]
    fn slice_contains(slice: &[u8], width: usize, target: u32) -> bool {
        let count = slice.len() / width;
        let (mut lo, mut hi) = (0, count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let ord = read_ordinal(slice, mid, width);
            match ord.cmp(&target) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return true,
            }
        }
        false
    }

    #[inline]
    fn contains(self, width: usize, target: u32) -> bool {
        match self {
            Self::Empty => false,
            Self::One(a) => Self::slice_contains(a, width, target),
            Self::Two(a, b) => {
                Self::slice_contains(a, width, target) || Self::slice_contains(b, width, target)
            }
        }
    }

    #[inline]
    fn for_each(self, width: usize, mut f: impl FnMut(u32) -> bool) -> bool {
        match self {
            Self::Empty => true,
            Self::One(a) => visit_slice(a, width, &mut f),
            Self::Two(a, b) => visit_slice(a, width, &mut f) && visit_slice(b, width, &mut f),
        }
    }
}

#[inline]
fn read_ordinal(slice: &[u8], idx: usize, width: usize) -> u32 {
    let at = idx * width;
    if width == 2 {
        u32::from(u16::from_le_bytes(
            slice[at..at + 2].try_into().expect("two-byte ordinal"),
        ))
    } else {
        u32::from_le_bytes(slice[at..at + 4].try_into().expect("four-byte ordinal"))
    }
}

#[inline]
fn visit_slice(slice: &[u8], width: usize, f: &mut impl FnMut(u32) -> bool) -> bool {
    for chunk in slice.chunks_exact(width) {
        let ord = if width == 2 {
            u32::from(u16::from_le_bytes(
                chunk.try_into().expect("two-byte ordinal"),
            ))
        } else {
            u32::from_le_bytes(chunk.try_into().expect("four-byte ordinal"))
        };
        if !f(ord) {
            return false;
        }
    }
    true
}

impl Image {
    fn lookup_column<'a>(
        &self,
        pin: &'a OnceCell<PageFile>,
        column: &Column,
        value: &[u8],
    ) -> &'a [u8] {
        let hash = if column.compact {
            self.hasher.hash_one(fingerprint(&self.hasher, value))
        } else {
            self.hasher.hash_one(value)
        };
        if !self
            .filter
            .may_contain(self.hasher.hash_one((column.start, hash)))
        {
            return &[];
        }
        let file = pin.get_or_init(|| {
            LABEL_PAGE_FAULTS.fetch_add(1, Ordering::Relaxed);
            self.file.clone()
        });
        let data = &file.as_ref()[column.start..];
        let (keys, ordinals) = data.split_at(column.keys * KEY);
        let ord_w = self.ordinal_width as usize;
        let key = |i: usize| {
            let at = i * KEY;
            u64::from_le_bytes(keys[at..at + 8].try_into().expect("eight-byte value hash"))
        };
        let end = |i: usize| {
            if i == 0 {
                return 0;
            }
            let at = i * KEY;
            ord_w
                * u32::from_le_bytes(keys[at - 4..at].try_into().expect("four-byte posting end"))
                    as usize
        };
        let (mut lo, mut hi) = (0, column.keys);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if key(mid) < hash {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        while hi < column.keys && key(hi) == hash {
            hi += 1;
        }
        &ordinals[end(lo)..end(hi)]
    }

    /// Look up `(scope, name, value)` across both exact and compact columns if
    /// present in this image.
    fn lookup<'a>(
        &self,
        pin: &'a OnceCell<PageFile>,
        scope: ScopeId,
        name: &[u8],
        value: &[u8],
    ) -> ImagePosting<'a> {
        let start = self
            .columns
            .partition_point(|c| (c.scope, &*c.name) < (scope, name));
        let mut first: Option<&'a [u8]> = None;
        for col in &self.columns[start..] {
            if col.scope != scope || &*col.name != name {
                break;
            }
            let slice = self.lookup_column(pin, col, value);
            if slice.is_empty() {
                continue;
            }
            match first {
                None => first = Some(slice),
                Some(a) => return ImagePosting::Two(a, slice),
            }
        }
        match first {
            None => ImagePosting::Empty,
            Some(a) => ImagePosting::One(a),
        }
    }
}

#[inline]
fn decode_id(data: &[u8], ord: u32) -> SeriesId {
    let at = ord as usize * ID;
    SeriesId(u64::from_le_bytes(
        data[at..at + ID].try_into().expect("eight-byte series ID"),
    ))
}

impl Pages {
    pub(super) fn stats(&self) -> LabelIndexStats {
        self.stats
    }

    #[cfg(test)]
    pub(super) fn image_shapes(&self) -> Vec<(usize, u8)> {
        self.images
            .iter()
            .map(|img| (img.series_count, img.ordinal_width))
            .collect()
    }

    pub(super) fn append_metric(
        &self,
        scope: ScopeId,
        metric: &[u8],
        limit: usize,
        bounds: Option<&SlotLocalBounds>,
        ids: &mut Vec<SeriesId>,
    ) -> Option<()> {
        for image in &self.images {
            if bounds.is_some_and(|b| !image.slot_bounds.overlaps(b)) {
                LABEL_PAGE_SKIPPED.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            LABEL_PAGE_PROBES.fetch_add(1, Ordering::Relaxed);
            let file = OnceCell::new();
            let posting = image.lookup(&file, scope, b"__name__", metric);
            if posting.is_empty() {
                continue;
            }
            let ord_w = image.ordinal_width as usize;
            let data = file.get().expect("nonempty posting pins its page").as_ref();
            if let Some(b) = bounds {
                let mut ok = true;
                posting.for_each(ord_w, |ord| {
                    let id = decode_id(data, ord);
                    if b.may_contain(id) {
                        if ids.len() >= limit {
                            ok = false;
                            return false;
                        }
                        ids.push(id);
                    }
                    true
                });
                if !ok {
                    return None;
                }
            } else {
                let count = posting.ord_count(ord_w);
                if count > limit.checked_sub(ids.len())? {
                    return None;
                }
                ids.try_reserve_exact(count).ok()?;
                posting.for_each(ord_w, |ord| {
                    ids.push(decode_id(data, ord));
                    true
                });
            }
        }
        Some(())
    }

    pub(super) fn append_candidates(
        &self,
        scope: ScopeId,
        clauses: &[Vec<LabelTerm<'_>>],
        bounds: Option<&SlotLocalBounds>,
        ids: &mut Vec<SeriesId>,
        admit: &mut impl FnMut(usize) -> bool,
    ) -> Option<()> {
        for image in &self.images {
            if bounds.is_some_and(|b| !image.slot_bounds.overlaps(b)) {
                LABEL_PAGE_SKIPPED.fetch_add(1, Ordering::Relaxed);
                continue;
            }
            LABEL_PAGE_PROBES.fetch_add(1, Ordering::Relaxed);
            // Each lookup owns a short-lived pin. The shared handle never
            // faults in data and remains available to the trimming worker.
            let file = OnceCell::new();
            let ord_w = image.ordinal_width as usize;
            let mut postings: smallvec::SmallVec<[ImagePosting<'_>; 4]> = smallvec::SmallVec::new();
            'branch: for terms in clauses {
                // Intersect all required exact equalities per OR branch.
                // Unknown branches force the caller's complete fallback.
                postings.clear();
                // Try selective labels first. A negative filter hit for a
                // new pod can then skip even the ubiquitous metric's page.
                for metric in [false, true] {
                    for term in terms {
                        let LabelTerm::Require {
                            name,
                            values: ValueSelector::Exact(value),
                        } = term
                        else {
                            continue;
                        };
                        if (*name == b"__name__") != metric {
                            continue;
                        }
                        let found = image.lookup(&file, scope, name, value);
                        if found.is_empty() {
                            continue 'branch;
                        }
                        postings.push(found);
                    }
                }
                if postings.is_empty() {
                    return None;
                }
                let (min_idx, _) = postings
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, p)| p.ord_count(ord_w))
                    .expect("nonempty postings");
                let shortest = postings.swap_remove(min_idx);
                let data = file.get().expect("nonempty posting pins its page").as_ref();

                if postings.is_empty() && bounds.is_none() {
                    let count = shortest.ord_count(ord_w);
                    admit(ids.len().checked_add(count)?).then_some(())?;
                    ids.reserve(count);
                    shortest.for_each(ord_w, |ord| {
                        ids.push(decode_id(data, ord));
                        true
                    });
                } else {
                    let mut ok = true;
                    shortest.for_each(ord_w, |ord| {
                        if postings.iter().all(|other| other.contains(ord_w, ord)) {
                            let id = decode_id(data, ord);
                            if bounds.is_none_or(|b| b.may_contain(id)) {
                                let Some(next) = ids.len().checked_add(1) else {
                                    ok = false;
                                    return false;
                                };
                                if !admit(next) {
                                    ok = false;
                                    return false;
                                }
                                ids.push(id);
                            }
                        }
                        true
                    });
                    if !ok {
                        return None;
                    }
                }
            }
        }
        Some(())
    }
}

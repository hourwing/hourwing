// SPDX-License-Identifier: Apache-2.0

//! Snapshot a selected read without cloning the series directory or opening
//! unrelated parts. Take candidate IDs from the label index when the matchers
//! restrict them, otherwise from the time indexes, then apply the caller's
//! matchers before decoding their sample pages.
//!
//! Part time indexes come from the pinned catalog and page indexes from the
//! pool's [`PartPagesCache`], so a read decodes only the pages it visits.

use super::*;
use crate::codec::PageIndexEntry;
use crate::l1_part::hash_shard_for_series;
use crate::part_pages::{keep_listed, record_candidates_examined, PageBuffers, PartPages};
use hourwing_tablet_contract::parts::{
    origin_bounds_fully_visible, SeriesIdBitmap, SeriesTimeBounds, SeriesTimeIndex, SeriesTimeView,
    SlotLocalBounds,
};
use hourwing_tablet_contract::LabelTerm;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

mod entity;
mod entity_groups;
mod inspection;
mod tiered;
mod tiered_exemplars;
pub use inspection::InspectionRead;

type L0Catalog = Arc<BTreeMap<u64, L0PartMeta>>;
type L1Catalog = Arc<BTreeMap<u64, SingleScopePartMeta>>;
type CandidateIds<'a> = Box<dyn Iterator<Item = SeriesId> + 'a>;
type StopCandidateIds<'a, E> = Box<dyn Iterator<Item = std::result::Result<SeriesId, E>> + 'a>;

pub struct SelectedReadView<F: Fs> {
    scope: ScopeId,
    watermark: ReadWatermark,
    directory: Arc<ReplicaSeriesDirectory>,
    staging: StagingRows,
    /// Single-window cost hint only. Scans always use the caller's full union.
    staging_window: Option<TimeRange>,
    /// Query windows pinned when opening this view (used for sound `SlotLocalBounds`).
    windows: Vec<TimeRange>,
    /// The pinned catalogs, which describe every pinned part below.
    l0_parts: L0Catalog,
    l1_parts: L1Catalog,
    l0: Vec<(u64, PartHandle<F>)>,
    l1: Vec<(u64, PartHandle<F>)>,
    part_pages: Arc<PartPagesCache>,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    pub fn open_selected_read_view(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        watermark: ReadWatermark,
        windows: &[TimeRange],
    ) -> Result<SelectedReadView<F>> {
        self.pin_selected_parts(tablet, scope, watermark, windows, |_, _, _, _| false)
    }

    fn pin_selected_parts(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        watermark: ReadWatermark,
        windows: &[TimeRange],
        index_suffices: impl Fn(TimeRange, OriginSeq, OriginSeq, ReadWatermark) -> bool,
    ) -> Result<SelectedReadView<F>> {
        let state = self
            .tablets
            .get(&tablet)
            .ok_or(ContractError::UnknownTablet(tablet))?;
        let watermark = ReadWatermark::new(
            watermark.epoch,
            watermark.committed_seq.min(state.fence.committed_seq),
        );
        // Pin handles and in-memory state while the caller holds the storage lock.
        let read = matches!(
            state.fence.role,
            TabletRole::Primary | TabletRole::Secondary
        ) && !windows.is_empty();
        let pin = |name| self.part_pins.pin(self.root.join(name));
        let mut l0 = Vec::new();
        let mut l1 = Vec::new();
        if read {
            for part in state.l0_parts.values() {
                if part.section_for_scope(scope).is_some_and(|s| {
                    s.sample_count > 0
                        && overlaps(windows, s.section_time_range)
                        && !index_suffices(
                            s.section_time_range,
                            s.min_origin,
                            s.max_origin,
                            watermark,
                        )
                }) {
                    l0.push((part.part_id, pin(l0_part_filename(part.part_id))));
                }
            }
            for part in state.l1_parts.values() {
                if part.scope_id == scope
                    && part.sample_count > 0
                    && overlaps(windows, part.time_window)
                    && !index_suffices(
                        part.time_window,
                        part.min_origin,
                        part.max_origin,
                        watermark,
                    )
                {
                    l1.push((part.part_id, pin(l1_part_filename(part.part_id))));
                }
            }
        }
        Ok(SelectedReadView {
            scope,
            watermark,
            directory: Arc::clone(&state.directory),
            staging: if read {
                state.committed_staging()
            } else {
                StagingRows::new()
            },
            staging_window: match windows {
                [window] => Some(*window),
                _ => None,
            },
            windows: windows.to_vec(),
            l0_parts: Arc::clone(&state.l0_parts),
            l1_parts: Arc::clone(&state.l1_parts),
            l0,
            l1,
            part_pages: Arc::clone(&self.part_pages),
        })
    }
}

fn overlaps(windows: &[TimeRange], range: TimeRange) -> bool {
    windows
        .iter()
        .any(|window| window.intersect(range).is_some())
}

fn staged_in(
    scope: ScopeId,
    watermark: ReadWatermark,
    windows: &[TimeRange],
) -> impl Fn(ScopeId, OriginSeq, i64) -> bool + '_ {
    move |owner, origin, ts| {
        owner == scope && origin.is_visible_at(watermark) && contains(windows, ts)
    }
}

fn candidate_ids<'a>(
    bounds: &'a SeriesTimeIndex,
    windows: &'a [TimeRange],
) -> impl Iterator<Item = SeriesId> + 'a {
    bounds
        .iter()
        .filter_map(|bound| overlaps(windows, bound.time_range).then_some(bound.series_id))
}

fn candidate_ids_with_stop<'a, E: 'a>(
    bounds: &'a SeriesTimeIndex,
    windows: &'a [TimeRange],
    stop: &'a dyn Fn() -> Option<E>,
) -> impl Iterator<Item = std::result::Result<SeriesId, E>> + 'a {
    let mut iter = bounds.iter();
    let mut scanned = 0usize;
    let mut done = false;
    std::iter::from_fn(move || {
        if done {
            return None;
        }
        for bound in iter.by_ref() {
            if scanned & 255 == 0 {
                if let Some(err) = stop() {
                    done = true;
                    return Some(Err(err));
                }
            }
            #[cfg(test)]
            tests::INDEX_BOUNDS_VISITS.set(tests::INDEX_BOUNDS_VISITS.get() + 1);
            scanned += 1;
            if overlaps(windows, bound.time_range) {
                return Some(Ok(bound.series_id));
            }
        }
        done = true;
        if scanned > 0 {
            if let Some(err) = stop() {
                return Some(Err(err));
            }
        }
        None
    })
}

pub(super) fn window_ids<'a>(
    indexes: &[&'a SeriesTimeIndex],
    range: &'a TimeRange,
) -> impl Iterator<Item = SeriesId> + 'a {
    let sources = indexes
        .iter()
        .map(|index| {
            Box::new(candidate_ids(index, std::slice::from_ref(range))) as CandidateIds<'a>
        })
        .collect();
    merged_candidate_ids(sources, None)
}

fn visible_def(
    directory: &ReplicaSeriesDirectory,
    scope: ScopeId,
    watermark: ReadWatermark,
    id: SeriesId,
) -> Option<SeriesDef> {
    directory
        .get(id)
        .filter(|def| def.scope_id == scope && def.first_origin.is_visible_at(watermark))
}

fn missing_part() -> ContractError {
    ContractError::CorruptFormat("pinned part missing from its catalog")
}

/// Count work in pinned sections, including staging. An unavailable count
/// disables the cost shortcut. The time scan still checks every matcher.
#[cfg(test)]
pub(super) fn window_candidates(
    directory: &ReplicaSeriesDirectory,
    scope: ScopeId,
    clauses: &[Vec<LabelTerm<'_>>],
    staged: usize,
    counts: impl Iterator<Item = usize>,
) -> Option<Vec<SeriesId>> {
    directory.label_candidates_for_window(scope, clauses, || {
        counts.fold(staged, usize::saturating_add)
    })
}

impl<F: Fs> SelectedReadView<F> {
    pub fn has_label_aliases(&self) -> bool {
        self.directory.has_label_aliases()
    }

    /// Ascending label-index candidates for the disjunction of `clauses`, a superset of the
    /// matching series. `None` when a clause cannot be restricted.
    pub fn label_candidates(&self, clauses: &[Vec<LabelTerm<'_>>]) -> Option<Vec<SeriesId>> {
        self.directory.label_candidates(self.scope, clauses)
    }

    /// Count only pinned sections. Lengths need no time-index or identity page reads.
    pub fn window_label_candidates(&self, clauses: &[Vec<LabelTerm<'_>>]) -> Option<Vec<SeriesId>> {
        let bounds = self.window_slot_bounds();
        if bounds.as_ref().is_some_and(SlotLocalBounds::is_empty) {
            return Some(Vec::new());
        }
        let l0 = self.l0.iter().map(|(id, _)| {
            self.l0_parts
                .get(id)
                .and_then(|part| part.section_for_scope(self.scope))
                .map_or(usize::MAX, |section| section.series_time_bounds.len())
        });
        let l1 = self.l1.iter().map(|(id, _)| {
            self.l1_parts
                .get(id)
                .map_or(usize::MAX, |part| part.series_time_bounds.len())
        });
        // Small eager hits need no chunk header inspection. All counts use
        // the same pinned snapshot as the eventual scan, outside the pool lock.
        let staged =
            std::iter::once_with(|| match self.staging_window {
                Some(window) if self.staging.compact_len() != 0 => self.staging.scan_len(
                    staged_in(self.scope, self.watermark, std::slice::from_ref(&window)),
                ),
                _ => self.staging.len(),
            });
        self.directory.label_candidates_for_window_bounds(
            self.scope,
            clauses,
            bounds.as_ref(),
            || {
                l0.chain(l1)
                    .chain(staged)
                    .fold(0usize, usize::saturating_add)
            },
        )
    }

    /// Build sound per-slot `[min_local, max_local]` bounds across all pinned
    /// L0/L1 parts and visible in-window staging rows. Returns `None` if any
    /// catalog entry is missing or windows are unspecified with non-empty staging.
    fn window_slot_bounds(&self) -> Option<SlotLocalBounds> {
        let mut bounds = SlotLocalBounds::new();
        for (part_id, _) in &self.l0 {
            let part = self.l0_parts.get(part_id)?;
            if let Some(section) = part.section_for_scope(self.scope) {
                if let Some(pages) = self.part_pages.peek_l0(part, section) {
                    pages.merge_slot_bounds(&section.series_time_bounds, &mut bounds);
                } else {
                    section
                        .series_time_bounds
                        .merge_slot_local_bounds(&mut bounds);
                }
            }
        }
        for (part_id, _) in &self.l1 {
            let part = self.l1_parts.get(part_id)?;
            if let Some(pages) = self.part_pages.peek_l1(part) {
                pages.merge_slot_bounds(&part.series_time_bounds, &mut bounds);
            } else {
                part.series_time_bounds.merge_slot_local_bounds(&mut bounds);
            }
        }
        if !self.staging.is_empty() {
            let win_slice: &[TimeRange] = if !self.windows.is_empty() {
                &self.windows
            } else if let Some(w) = self.staging_window.as_ref() {
                std::slice::from_ref(w)
            } else {
                return None;
            };
            let visible = staged_in(self.scope, self.watermark, win_slice);
            for row in self.staging.indexed_chunks(&visible) {
                if visible(row.scope, row.origin, row.timestamp_ms) {
                    bounds.record(row.series_id);
                }
            }
        }
        Some(bounds)
    }

    /// `select` supplies the sorted, disjoint windows for this definition.
    /// `visit` sees only IDs with actual committed rows in one of those windows.
    pub fn visit_series<E>(
        self,
        windows: &[TimeRange],
        select: impl Fn(&SeriesDef, &mut Vec<TimeRange>),
        storage_error: impl Fn(ContractError) -> E,
        visit: impl FnMut(&SeriesDef, Vec<TimedSample>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.visit_series_selected(
            windows,
            None,
            |def, out| {
                select(def, out);
                false
            },
            storage_error,
            visit,
        )
    }

    /// Visits matching series. When `select` returns `true`, every window written into `out`
    /// requires only the single latest visible LWW sample per window (instant-vector pushdown),
    /// allowing older L0/L1 parts and pages to be skipped without decompression.
    ///
    /// `candidates`, ascending, limits the visit to those IDs. It must contain every series
    /// `select` accepts; [`Self::label_candidates`] provides such a set.
    pub fn visit_series_selected<E>(
        self,
        windows: &[TimeRange],
        candidates: Option<&[SeriesId]>,
        select: impl Fn(&SeriesDef, &mut Vec<TimeRange>) -> bool,
        storage_error: impl Fn(ContractError) -> E,
        visit: impl FnMut(&SeriesDef, Vec<TimedSample>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        self.visit_series_selected_with_stop(
            windows,
            candidates,
            select,
            || None,
            storage_error,
            visit,
        )
    }

    /// Same as [`Self::visit_series_selected`], checking `stop()` cooperatively
    /// before opening each part, every 4096 staging rows, and every 256 candidates
    /// (before matcher filtering so all-miss scans still terminate promptly).
    pub fn visit_series_selected_with_stop<E>(
        self,
        windows: &[TimeRange],
        candidates: Option<&[SeriesId]>,
        select: impl Fn(&SeriesDef, &mut Vec<TimeRange>) -> bool,
        stop: impl Fn() -> Option<E>,
        storage_error: impl Fn(ContractError) -> E,
        mut visit: impl FnMut(&SeriesDef, Vec<TimedSample>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        let Self {
            scope,
            watermark,
            directory,
            staging: staged_rows,
            staging_window: _,
            windows: _,
            l0_parts,
            l1_parts,
            l0: l0_files,
            l1: l1_files,
            part_pages,
        } = self;
        // Both file lists are pinned in ascending part ID order. Full scans
        // need that order to resolve exact origin ties, including old WAL
        // frames with the same origin in two different checkpoints.
        // Only an explicit empty superset rules out every clause and alias.
        // Still validate each pinned part against the catalog, in order.
        let empty = matches!(candidates, Some([]));
        let mut cursors = Vec::with_capacity(if empty {
            0
        } else {
            l1_files.len() + l0_files.len()
        });
        for (part_id, file) in l1_files {
            if let Some(err) = stop() {
                return Err(err);
            }
            let meta = l1_parts
                .get(&part_id)
                .ok_or_else(missing_part)
                .map_err(&storage_error)?;
            if let Some(cursor) = SeriesCursor::l1(meta, file, &part_pages, watermark, candidates)
                .map_err(&storage_error)?
            {
                cursors.push(cursor);
            }
        }
        for (part_id, file) in l0_files {
            if let Some(err) = stop() {
                return Err(err);
            }
            let meta = l0_parts
                .get(&part_id)
                .ok_or_else(missing_part)
                .map_err(&storage_error)?;
            if let Some(cursor) =
                SeriesCursor::l0(meta, scope, file, &part_pages, watermark, candidates)
                    .map_err(&storage_error)?
            {
                cursors.push(cursor);
            }
        }
        if empty {
            return Ok(());
        }
        let mut by_recency = Vec::new();

        // Keep positions in the pinned snapshot in WAL order. Even a full-window
        // scan stores only an index per match. Matcher checks still run once per ID.
        let mut staging: BTreeMap<SeriesId, Vec<staging::RowIndex>> = BTreeMap::new();
        let visible = staged_in(scope, watermark, windows);
        for (staged_idx, row) in staged_rows.indexed_chunks(&visible).enumerate() {
            if staged_idx & 4095 == 0 {
                if let Some(err) = stop() {
                    return Err(err);
                }
            }
            #[cfg(test)]
            tests::STAGED_VISITS.set(tests::STAGED_VISITS.get() + 1);
            if !visible(row.scope, row.origin, row.timestamp_ms)
                || candidates.is_some_and(|ids| ids.binary_search(&row.series_id).is_err())
            {
                continue;
            }
            staging.entry(row.series_id).or_default().push(row.index);
        }

        // Candidate IDs in strictly ascending order, so each L0/L1 page cursor advances
        // monotonically and decompresses each page at most once.
        let stop_ref: &dyn Fn() -> Option<E> = &stop;
        let indexed_rows = cursors
            .iter()
            .map(|cursor| cursor.bounds.len())
            .sum::<usize>()
            + staging.len();
        let probes_per_id = cursors.len() + 1;
        let probe = candidates.filter(|ids| ids.len().saturating_mul(probes_per_id) < indexed_rows);
        let candidate_order: StopCandidateIds<'_, E> = match probe {
            Some(ids) => Box::new(ids.iter().copied().map(Ok)),
            None => {
                // Each iterator pins the shared index blocks independently of the
                // mutable page cursor, so we can decode rows before the merge ends.
                let mut sources: Vec<StopCandidateIds<'_, E>> = Vec::with_capacity(probes_per_id);
                for cursor in &cursors {
                    sources.push(Box::new(candidate_ids_with_stop(
                        cursor.index,
                        windows,
                        stop_ref,
                    )));
                }
                sources.push(Box::new(staging.keys().copied().map(Ok)));
                Box::new(merged_candidate_ids_with_stop(
                    sources, candidates, stop_ref,
                )?)
            }
        };

        let mut selected = Vec::new();
        let mut best_multi: Vec<Latest> = Vec::new();
        let mut scratch = ScanScratch::default();
        let mut examined = 0u64;
        for item in candidate_order {
            let id = match item {
                Ok(id) => id,
                Err(err) => {
                    record_candidates_examined(examined);
                    return Err(err);
                }
            };
            if examined & 255 == 0 {
                if let Some(err) = stop_ref() {
                    record_candidates_examined(examined);
                    return Err(err);
                }
            }
            examined += 1;
            if probe.is_some()
                && !staging.contains_key(&id)
                && !cursors.iter().any(|c| c.may_have_rows(id, windows))
            {
                continue;
            }
            let Some(def) = visible_def(&directory, scope, watermark, id) else {
                continue;
            };
            selected.clear();
            let latest_only = select(&def, &mut selected);
            if selected.is_empty() {
                continue;
            }
            if latest_only && by_recency.is_empty() {
                by_recency.extend(0..cursors.len());
                by_recency.sort_unstable_by_key(|&i| Reverse(cursors[i].time_range.max_ts));
            }
            if latest_only && selected.len() == 1 {
                let win = selected[0];
                let mut best = None;
                if let Some(staged) = staging.get(&id) {
                    for &index in staged {
                        let row = staged_rows.sample_at(index);
                        if win.min_ts <= row.timestamp_ms && row.timestamp_ms <= win.max_ts {
                            consider_latest(&mut best, &row, Source::Staging);
                        }
                    }
                }
                for &index in &by_recency {
                    cursors[index]
                        .scan_latest_single(id, watermark, win, &mut best, &mut scratch)
                        .map_err(&storage_error)?;
                }
                if let Some((row, _)) = best {
                    visit(&def, vec![row])?;
                }
            } else if latest_only {
                best_multi.clear();
                best_multi.resize(selected.len(), None);
                if let Some(staged) = staging.get(&id) {
                    for &index in staged {
                        consider_latest_multi(
                            &mut best_multi,
                            &selected,
                            &staged_rows.sample_at(index),
                            Source::Staging,
                        );
                    }
                }
                for &index in &by_recency {
                    cursors[index]
                        .scan_latest_multi(id, watermark, &selected, &mut best_multi, &mut scratch)
                        .map_err(&storage_error)?;
                }
                let mut dedup: BTreeMap<i64, TimedSample> = BTreeMap::new();
                for (slot, _) in best_multi.iter_mut().filter_map(Option::take) {
                    match dedup.entry(slot.timestamp_ms) {
                        std::collections::btree_map::Entry::Vacant(v) => {
                            v.insert(slot);
                        }
                        std::collections::btree_map::Entry::Occupied(mut o) => {
                            if slot.origin > o.get().origin {
                                o.insert(slot);
                            }
                        }
                    }
                }
                if !dedup.is_empty() {
                    visit(&def, dedup.into_values().collect())?;
                }
            } else {
                // Later sources win exact origin ties: L1, then L0, then staging.
                let mut rows = BTreeMap::new();
                for cursor in &mut cursors {
                    cursor
                        .append_series(id, watermark, &selected, &mut rows, &mut scratch)
                        .map_err(&storage_error)?;
                }
                if let Some(staged) = staging.get(&id) {
                    for &index in staged {
                        let row = staged_rows.sample_at(index);
                        if contains(&selected, row.timestamp_ms) {
                            upsert_lww(&mut rows, row.into_owned());
                        }
                    }
                }
                if !rows.is_empty() {
                    visit(&def, rows.into_values().collect())?;
                }
            }
        }
        record_candidates_examined(examined);
        Ok(())
    }
}

/// Keep one head per source, even when a cold posting miss admits the whole window.
fn merged_candidate_ids<'a>(
    mut sources: Vec<CandidateIds<'a>>,
    mut allowed: Option<&'a [SeriesId]>,
) -> impl Iterator<Item = SeriesId> + 'a {
    let mut heap: BinaryHeap<Reverse<(SeriesId, usize)>> = sources
        .iter_mut()
        .enumerate()
        .filter_map(|(number, ids)| ids.next().map(|id| Reverse((id, number))))
        .collect();
    let mut previous = None;
    std::iter::from_fn(move || {
        while let Some(Reverse((id, source))) = heap.pop() {
            if let Some(next) = sources[source].next() {
                heap.push(Reverse((next, source)));
            }
            if previous.replace(id) == Some(id) {
                continue;
            }
            if let Some(rest) = allowed {
                let rest = &rest[rest.partition_point(|other| *other < id)..];
                allowed = Some(rest);
                if *rest.first()? != id {
                    continue;
                }
            }
            return Some(id);
        }
        None
    })
}

/// Same as [`merged_candidate_ids`], propagating cancellation during both
/// initial heap seeding and k-way merge traversal (every <= 256 pops).
fn merged_candidate_ids_with_stop<'a, E: 'a>(
    mut sources: Vec<StopCandidateIds<'a, E>>,
    mut allowed: Option<&'a [SeriesId]>,
    stop: &'a dyn Fn() -> Option<E>,
) -> std::result::Result<impl Iterator<Item = std::result::Result<SeriesId, E>> + 'a, E> {
    let mut heap: BinaryHeap<Reverse<(SeriesId, usize)>> = BinaryHeap::with_capacity(sources.len());
    for (number, ids) in sources.iter_mut().enumerate() {
        if let Some(err) = stop() {
            return Err(err);
        }
        if let Some(next) = ids.next() {
            heap.push(Reverse((next?, number)));
        }
    }
    let mut previous = None;
    let mut popped = 0usize;
    let mut done = false;
    Ok(std::iter::from_fn(move || {
        if done {
            return None;
        }
        while let Some(Reverse((id, source))) = heap.pop() {
            if popped & 255 == 0 {
                if let Some(err) = stop() {
                    done = true;
                    return Some(Err(err));
                }
            }
            popped += 1;
            if let Some(next) = sources[source].next() {
                match next {
                    Ok(next_id) => heap.push(Reverse((next_id, source))),
                    Err(err) => {
                        done = true;
                        return Some(Err(err));
                    }
                }
            }
            if previous.replace(id) == Some(id) {
                continue;
            }
            if let Some(rest) = allowed {
                let rest = &rest[rest.partition_point(|other| *other < id)..];
                allowed = Some(rest);
                if *rest.first()? != id {
                    continue;
                }
            }
            return Some(Ok(id));
        }
        done = true;
        None
    }))
}

// Latest scans by time for pruning. Its tie break must still match full
// scans, down to the part ID within a layer and the row within a part.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Source {
    L1(u64),
    L0(u64),
    Staging,
}

type Latest = Option<(TimedSample, Source)>;

#[inline]
fn consider_latest(best: &mut Latest, row: &TimedSample, source: Source) {
    // An exact tie within a source goes to the last row, including across pages.
    if best.as_ref().is_none_or(|(cur, prev)| {
        (row.timestamp_ms, row.origin, source) >= (cur.timestamp_ms, cur.origin, *prev)
    }) {
        *best = Some((row.clone(), source));
    }
}

fn consider_latest_multi(
    slots: &mut [Latest],
    windows: &[TimeRange],
    row: &TimedSample,
    source: Source,
) {
    for (slot, win) in slots.iter_mut().zip(windows.iter()) {
        if win.min_ts <= row.timestamp_ms && row.timestamp_ms <= win.max_ts {
            consider_latest(slot, row, source);
        }
    }
}

/// A scan decodes one page at a time, even when many parts remain pinned.
#[derive(Default)]
struct ScanScratch {
    page: PageBuffers,
    spare: Vec<TimedSample>,
}

/// The read scope's rows in one pinned part: the catalog's time index and the cached pages.
struct SeriesCursor<'a, Fl: File> {
    source: Source,
    file: Fl,
    pages: Arc<PartPages>,
    time_range: TimeRange,
    // A shared ID column is searched through the pinned view below. Only
    // independent bitmaps need a separate membership check.
    independent_bitmap: Option<&'a SeriesIdBitmap>,
    index: &'a SeriesTimeIndex,
    bounds: SeriesTimeView<'a>,
    /// `(shard, fanout)` of a hash-split L1 part, `(0, 0)` otherwise.
    hash_shard: (u16, u8),
    whole_visible: bool,
    /// The only series the read visits, ascending. Pages decode just their rows.
    candidates: Option<&'a [SeriesId]>,
    page_hint: usize,
    cached_page: Option<(usize, Vec<TimedSample>)>,
}

impl<'a, Fl: File> SeriesCursor<'a, Fl> {
    /// Skip the time-index pin for empty candidates only after validating
    /// the page index. L0 may also have no section for this scope.
    fn l0(
        meta: &'a L0PartMeta,
        scope: ScopeId,
        file: Fl,
        cache: &PartPagesCache,
        watermark: ReadWatermark,
        candidates: Option<&'a [SeriesId]>,
    ) -> Result<Option<Self>> {
        let Some(section) = meta.section_for_scope(scope) else {
            return Ok(None);
        };
        let (pages, file) = cache.l0(meta, scope, file)?;
        if matches!(candidates, Some([])) {
            return Ok(None);
        }
        Ok(Some(Self {
            source: Source::L0(meta.part_id),
            file,
            pages,
            time_range: section.section_time_range,
            independent_bitmap: (!section
                .series_bitmap
                .shares_index(&section.series_time_bounds))
            .then_some(&section.series_bitmap),
            index: &section.series_time_bounds,
            bounds: section.series_time_bounds.view(),
            hash_shard: (0, 0),
            whole_visible: section.is_fully_visible_at(watermark),
            candidates,
            page_hint: 0,
            cached_page: None,
        }))
    }

    fn l1(
        meta: &'a SingleScopePartMeta,
        file: Fl,
        cache: &PartPagesCache,
        watermark: ReadWatermark,
        candidates: Option<&'a [SeriesId]>,
    ) -> Result<Option<Self>> {
        let (pages, file) = cache.l1(meta, file)?;
        if matches!(candidates, Some([])) {
            return Ok(None);
        }
        Ok(Some(Self {
            source: Source::L1(meta.part_id),
            file,
            pages,
            time_range: meta.time_window,
            independent_bitmap: (!meta.series_bitmap.shares_index(&meta.series_time_bounds))
                .then_some(&meta.series_bitmap),
            index: &meta.series_time_bounds,
            bounds: meta.series_time_bounds.view(),
            hash_shard: meta.hash_shard,
            whole_visible: meta.is_fully_visible_at(watermark),
            candidates,
            page_hint: 0,
            cached_page: None,
        }))
    }

    /// Apply cheap filters before looking up both membership and time bounds.
    fn passes_filters(&self, series_id: SeriesId) -> bool {
        let (shard, fanout) = self.hash_shard;
        (fanout == 0 || hash_shard_for_series(series_id, fanout) == shard)
            && self
                .independent_bitmap
                .is_none_or(|bitmap| bitmap.contains(series_id))
    }

    fn series_bounds(&self, series_id: SeriesId) -> Option<TimeRange> {
        self.bounds.lookup(series_id)
    }

    /// Whether this part's time index places `series_id` in one of `windows`.
    fn may_have_rows(&self, series_id: SeriesId, windows: &[TimeRange]) -> bool {
        overlaps(windows, self.time_range)
            && self.passes_filters(series_id)
            && self
                .series_bounds(series_id)
                .is_some_and(|bounds| overlaps(windows, bounds))
    }

    /// Whether the time index rules out rows of `series_id` in `windows`.
    fn skips(&self, series_id: SeriesId, windows: &[TimeRange]) -> bool {
        !overlaps(windows, self.time_range)
            || !self.passes_filters(series_id)
            || self
                .series_bounds(series_id)
                .map_or(self.independent_bitmap.is_none(), |bounds| {
                    !overlaps(windows, bounds)
                })
    }

    /// The rows of `series_id` in page `idx`, decoding the page unless it is cached. With
    /// candidates, only their runs are decoded.
    fn page_rows<'scan>(
        &'scan mut self,
        idx: usize,
        page: &PageIndexEntry,
        series_id: SeriesId,
        scratch: &'scan mut ScanScratch,
    ) -> Result<&'scan [TimedSample]> {
        if self
            .cached_page
            .as_ref()
            .is_none_or(|&(cached, _)| cached != idx)
        {
            let mut decoded = self
                .cached_page
                .take()
                .map(|(_, rows)| rows)
                .unwrap_or_else(|| std::mem::take(&mut scratch.spare));
            decoded.clear();
            self.pages.read_rows(
                &self.file,
                page,
                &mut scratch.page,
                keep_listed(self.candidates, page.first_sid),
                &mut decoded,
            )?;
            self.cached_page = Some((idx, decoded));
        }
        // All candidate runs were decoded in ID order. Once the last one is
        // reached, no later ID can need this page, even on a split series.
        if let Some((_, rows)) = self
            .cached_page
            .take_if(|(_, rows)| rows.last().is_none_or(|row| row.series_id <= series_id))
        {
            self.page_hint = idx + 1;
            scratch.spare = rows;
            let start = scratch
                .spare
                .partition_point(|row| row.series_id < series_id);
            return Ok(&scratch.spare[start..]);
        }
        let rows = &self
            .cached_page
            .as_ref()
            .expect("page has later candidates")
            .1;
        let start = rows.partition_point(|row| row.series_id < series_id);
        let len = rows[start..].partition_point(|row| row.series_id == series_id);
        Ok(&rows[start..start + len])
    }

    fn append_series(
        &mut self,
        series_id: SeriesId,
        watermark: ReadWatermark,
        selected: &[TimeRange],
        rows: &mut BTreeMap<(SeriesId, i64), TimedSample>,
        scratch: &mut ScanScratch,
    ) -> Result<()> {
        if self.skips(series_id, selected) {
            return Ok(());
        }
        let pages = Arc::clone(&self.pages);
        self.page_hint = first_page_from(pages.pages(), self.page_hint, series_id);
        for (idx, page) in pages.pages().iter().enumerate().skip(self.page_hint) {
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page_overlaps_any(page, selected) {
                continue;
            }
            let page_visible = self.whole_visible
                || origin_bounds_fully_visible(page.min_origin, page.max_origin, watermark);
            for s in self.page_rows(idx, page, series_id, scratch)? {
                if contains(selected, s.timestamp_ms)
                    && (page_visible || s.origin.is_visible_at(watermark))
                {
                    upsert_lww(rows, s.clone());
                }
            }
        }
        Ok(())
    }

    fn scan_latest_single(
        &mut self,
        series_id: SeriesId,
        watermark: ReadWatermark,
        win: TimeRange,
        best: &mut Latest,
        scratch: &mut ScanScratch,
    ) -> Result<()> {
        let source = self.source;
        let older = |max_ts: i64, best: &Latest| {
            best.as_ref()
                .is_some_and(|(cur, _)| max_ts < cur.timestamp_ms)
        };
        if self.time_range.intersect(win).is_none()
            || older(self.time_range.max_ts, best)
            || !self.passes_filters(series_id)
        {
            return Ok(());
        }
        if let Some(bounds) = self.series_bounds(series_id) {
            if bounds.intersect(win).is_none() || older(bounds.max_ts, best) {
                return Ok(());
            }
        } else if self.independent_bitmap.is_none() {
            return Ok(());
        }
        let pages = Arc::clone(&self.pages);
        self.page_hint = first_page_from(pages.pages(), self.page_hint, series_id);
        for (idx, page) in pages.pages().iter().enumerate().skip(self.page_hint) {
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page.overlaps_time(win) || older(page.max_ts, best)
            {
                continue;
            }
            let page_visible = self.whole_visible
                || origin_bounds_fully_visible(page.min_origin, page.max_origin, watermark);
            for s in self.page_rows(idx, page, series_id, scratch)? {
                if win.min_ts <= s.timestamp_ms
                    && s.timestamp_ms <= win.max_ts
                    && (page_visible || s.origin.is_visible_at(watermark))
                {
                    consider_latest(best, s, source);
                }
            }
        }
        Ok(())
    }

    fn scan_latest_multi(
        &mut self,
        series_id: SeriesId,
        watermark: ReadWatermark,
        selected: &[TimeRange],
        slots: &mut [Latest],
        scratch: &mut ScanScratch,
    ) -> Result<()> {
        let source = self.source;
        if self.skips(series_id, selected) {
            return Ok(());
        }
        let pages = Arc::clone(&self.pages);
        self.page_hint = first_page_from(pages.pages(), self.page_hint, series_id);
        for (idx, page) in pages.pages().iter().enumerate().skip(self.page_hint) {
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page_overlaps_any(page, selected) {
                continue;
            }
            let page_visible = self.whole_visible
                || origin_bounds_fully_visible(page.min_origin, page.max_origin, watermark);
            for s in self.page_rows(idx, page, series_id, scratch)? {
                if page_visible || s.origin.is_visible_at(watermark) {
                    consider_latest_multi(slots, selected, s, source);
                }
            }
        }
        Ok(())
    }
}

/// Index of the first page that can hold `series_id`, starting the search at `from`.
fn first_page_from(pages: &[PageIndexEntry], from: usize, series_id: SeriesId) -> usize {
    from + pages[from..].partition_point(|page| page.last_sid < series_id)
}

fn page_overlaps_any(page: &PageIndexEntry, windows: &[TimeRange]) -> bool {
    windows.iter().any(|&range| page.overlaps_time(range))
}

fn contains(windows: &[TimeRange], timestamp: i64) -> bool {
    windows
        .iter()
        .any(|window| window.min_ts <= timestamp && timestamp <= window.max_ts)
}

/// Snapshot committed exemplar read view pinned under the pool lock and decoded outside it.
///
/// Opens **zero** part files when no overlapping L0/L1 part contains exemplars for `scope`,
/// and touches **zero** bytes of any other scope's section in multi-scope L0 parts.
pub struct ExemplarReadView<F: Fs> {
    scope: ScopeId,
    watermark: ReadWatermark,
    range: TimeRange,
    directory: Arc<ReplicaSeriesDirectory>,
    staging_exemplars: Arc<Vec<(ScopeId, TimedExemplar)>>,
    l0_files: Vec<PartHandle<F>>,
    l1_files: Vec<PartHandle<F>>,
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// Pins open handles for all L0/L1 parts of `(tablet, scope)` that contain exemplars
    /// overlapping `range`, plus the live committed staging exemplars snapshot.
    pub fn open_exemplar_read_view(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        watermark: ReadWatermark,
        range: TimeRange,
    ) -> Result<ExemplarReadView<F>> {
        let state = self
            .tablets
            .get(&tablet)
            .ok_or(ContractError::UnknownTablet(tablet))?;
        let watermark = ReadWatermark::new(
            watermark.epoch,
            watermark.committed_seq.min(state.fence.committed_seq),
        );
        let read = matches!(
            state.fence.role,
            TabletRole::Primary | TabletRole::Secondary
        );
        let pin = |name| self.part_pins.pin(self.root.join(name));
        let mut l0_files = Vec::new();
        let mut l1_files = Vec::new();
        if read {
            for part in state.l0_parts.values() {
                if part.section_for_scope(scope).is_some_and(|s| {
                    s.exemplar_count > 0 && s.section_time_range.intersect(range).is_some()
                }) {
                    l0_files.push(pin(l0_part_filename(part.part_id)));
                }
            }
            for part in state.l1_parts.values() {
                if part.scope_id == scope
                    && part.exemplar_count > 0
                    && part.time_window.intersect(range).is_some()
                {
                    l1_files.push(pin(l1_part_filename(part.part_id)));
                }
            }
        }
        Ok(ExemplarReadView {
            scope,
            watermark,
            range,
            directory: Arc::clone(&state.directory),
            staging_exemplars: if read {
                Arc::clone(&state.staging_exemplars)
            } else {
                Arc::default()
            },
            l0_files,
            l1_files,
        })
    }
}

impl<F: Fs> ExemplarReadView<F> {
    pub fn has_label_aliases(&self) -> bool {
        self.directory.has_label_aliases()
    }

    pub fn label_candidates(&self, clauses: &[Vec<LabelTerm<'_>>]) -> Option<Vec<SeriesId>> {
        self.directory.label_candidates(self.scope, clauses)
    }

    pub fn is_empty_hint(&self) -> bool {
        self.l0_files.is_empty() && self.l1_files.is_empty() && self.staging_exemplars.is_empty()
    }

    /// Visits matching series with their visible, deduplicated, timestamp-sorted exemplars in `range`.
    pub fn visit_exemplars<E>(
        self,
        candidates: Option<&[SeriesId]>,
        matches_series: impl Fn(&SeriesDef) -> bool,
        storage_error: impl Fn(ContractError) -> E,
        mut visit: impl FnMut(&SeriesDef, Vec<TimedExemplar>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        if matches!(candidates, Some([])) || self.is_empty_hint() {
            return Ok(());
        }
        let Self {
            scope,
            watermark,
            range,
            directory,
            staging_exemplars,
            l0_files,
            l1_files,
        } = self;

        let mut by_series: BTreeMap<SeriesId, Vec<TimedExemplar>> = BTreeMap::new();
        let mut accept = |ex: TimedExemplar, whole_visible: bool| {
            if ex.timestamp_ms < range.min_ts
                || ex.timestamp_ms > range.max_ts
                || (!whole_visible && !ex.origin.is_visible_at(watermark))
                || candidates.is_some_and(|ids| ids.binary_search(&ex.series_id).is_err())
            {
                return;
            }
            by_series.entry(ex.series_id).or_default().push(ex);
        };

        for file in l1_files {
            let reader = L1PartReader::open(file).map_err(&storage_error)?;
            let meta = reader.meta();
            if meta.exemplar_count == 0 || meta.time_window.intersect(range).is_none() {
                continue;
            }
            if let Some(ids) = candidates {
                let (shard, fanout) = meta.hash_shard;
                if fanout > 0
                    && !ids
                        .iter()
                        .any(|&id| hash_shard_for_series(id, fanout) == shard)
                {
                    continue;
                }
            }
            let whole_visible = meta.is_fully_visible_at(watermark);
            reader
                .visit_exemplars(|ex| {
                    accept(ex, whole_visible);
                    Ok(())
                })
                .map_err(&storage_error)?;
        }

        for file in l0_files {
            let reader = L0PartReader::open(file).map_err(&storage_error)?;
            let Some(sec) = reader.summary_for_scope(scope) else {
                continue;
            };
            if sec.exemplar_count == 0 || sec.section_time_range.intersect(range).is_none() {
                continue;
            }
            let whole_visible = sec.is_fully_visible_at(watermark);
            reader
                .visit_scope_exemplars(scope, |ex| {
                    accept(ex, whole_visible);
                    Ok(())
                })
                .map_err(&storage_error)?;
        }

        for (e_scope, ex) in staging_exemplars.iter() {
            if *e_scope == scope {
                accept(ex.clone(), false);
            }
        }

        for (series_id, mut list) in by_series {
            let Some(def) = visible_def(&directory, scope, watermark, series_id) else {
                continue;
            };
            if !matches_series(&def) {
                continue;
            }
            list.sort_by(TimedExemplar::cmp_order);
            list.dedup_by(|a, b| a.same_point(b));
            if !list.is_empty() {
                visit(&def, list)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn test_snapshot(
    mut directory: ReplicaSeriesDirectory,
    cache: Option<&LabelCache>,
) -> Arc<ReplicaSeriesDirectory> {
    let Some(cache) = cache else {
        return Arc::new(directory);
    };
    for n in 1..=60 {
        let def = SeriesDef::new(
            ScopeId(1),
            SeriesId::encode(SlotId(1), n).unwrap(),
            vec![
                CanonicalLabel::new("__name__", "historical").unwrap(),
                CanonicalLabel::new("id", format!("{n:064}")).unwrap(),
            ],
            OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        )
        .unwrap();
        directory.apply_series_def(def).unwrap();
    }
    assert_eq!(cache.stats().demotions, 1);
    let mut directory = Arc::new(directory);
    let writer = hourwing_faultfs::RealFs::default()
        .page_writer(&std::env::temp_dir())
        .unwrap()
        .unwrap();
    let pages = directory.page_plan(1).unwrap().prepare(writer).unwrap();
    assert!(pages.install(&mut directory, None));
    assert_eq!(directory.paged_identities(), 64);
    directory
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::CrashFs;
    use hourwing_tablet_contract::{SampleValue, SlotRange, ValueSelector};
    use proptest::prelude::*;

    type Visited = Vec<(SeriesId, Vec<TimedSample>)>;

    thread_local! {
        pub(super) static STAGED_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub(super) static INDEX_BOUNDS_VISITS: std::cell::Cell<usize> =
            const { std::cell::Cell::new(0) };
    }

    #[test]
    fn selected_scan_releases_finished_pages_instead_of_pinning_every_historical_part() {
        let fs = CrashFs::new();
        let scope = ScopeId(1);
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(10));
        let cache = PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES);
        let first = SeriesId::encode(SlotId(0), 1).unwrap();
        let second = SeriesId::encode(SlotId(0), 2).unwrap();
        let candidate = [first];
        let window = TimeRange {
            min_ts: 0,
            max_ts: 10_000,
        };
        let row = |series_id, timestamp_ms| TimedSample {
            series_id,
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(timestamp_ms as f64),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        };
        let parts: Vec<_> = (1..=32)
            .map(|part| {
                let path = PathBuf::from(format!("/old-{part}.part"));
                let start = (part as i64 - 1) * 256;
                let samples = (start..start + 256)
                    .map(|stamp| row(first, stamp))
                    .chain(std::iter::once(row(second, start)))
                    .collect();
                let meta = write_l0_part_file(
                    &fs,
                    &path,
                    part,
                    TabletId(1),
                    BTreeMap::from([(scope, samples)]),
                    1,
                )
                .unwrap();
                (meta, path)
            })
            .collect();
        let mut cursors: Vec<_> = parts
            .iter()
            .map(|(meta, path)| {
                SeriesCursor::l0(
                    meta,
                    scope,
                    fs.open(path, Open::READ).unwrap(),
                    &cache,
                    watermark,
                    Some(&candidate),
                )
                .unwrap()
                .unwrap()
            })
            .collect();
        let mut rows = BTreeMap::new();
        let mut scratch = ScanScratch::default();
        let mut reuse = None;
        for cursor in &mut cursors {
            cursor
                .append_series(first, watermark, &[window], &mut rows, &mut scratch)
                .unwrap();
            let buffer = scratch.spare.as_ptr();
            assert_eq!(buffer, *reuse.get_or_insert(buffer));
        }
        assert_eq!(rows.len(), 8192);
        assert!(rows
            .into_values()
            .eq((0..8192).map(|stamp| row(first, stamp))));
        let retained: usize = cursors
            .iter()
            .map(|cursor| {
                cursor
                    .cached_page
                    .as_ref()
                    .map_or(0, |(_, decoded)| decoded.capacity())
            })
            .sum();
        assert_eq!(retained, 0, "one selected series exhausted all 32 parts");
    }

    #[test]
    fn split_series_and_later_candidates_survive_reusing_scratch_across_cursors() {
        let fs = CrashFs::new();
        let path = Path::new("/split.part");
        let scope = ScopeId(1);
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(1));
        let first = SeriesId::encode(SlotId(0), 1).unwrap();
        let second = SeriesId::encode(SlotId(0), 2).unwrap();
        let row = |series_id, timestamp_ms| TimedSample {
            series_id,
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(timestamp_ms as f64),
            origin: OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        };
        let last = crate::codec::MAX_SAMPLES_PER_PAGE as i64;
        let samples = (0..=last)
            .map(|stamp| row(first, stamp))
            .chain([row(second, 1), row(second, 9)])
            .collect();
        let part = write_l1_part_file(
            &fs,
            path,
            L1PartBuildParams {
                part_id: 1,
                level: 1,
                tablet_id: TabletId(1),
                scope_id: scope,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            samples,
        )
        .unwrap();
        let cache = PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES);
        let open = || fs.open(path, Open::READ).unwrap();
        let mut full = SeriesCursor::l1(&part, open(), &cache, watermark, None)
            .unwrap()
            .unwrap();
        let mut scratch = ScanScratch::default();
        let window = TimeRange {
            min_ts: 0,
            max_ts: last,
        };
        let mut latest = None;
        full.scan_latest_single(first, watermark, window, &mut latest, &mut scratch)
            .unwrap();
        assert_eq!(latest.unwrap().0, row(first, last));
        assert!(full.cached_page.is_some());

        let candidates = [first];
        let mut other = SeriesCursor::l1(&part, open(), &cache, watermark, Some(&candidates))
            .unwrap()
            .unwrap();
        let mut rows = BTreeMap::new();
        other
            .append_series(first, watermark, &[window], &mut rows, &mut scratch)
            .unwrap();
        assert!(rows
            .into_values()
            .eq((0..=last).map(|stamp| row(first, stamp))));
        assert!(other.cached_page.is_none());
        assert_eq!(other.page_hint, other.pages.pages().len());

        let windows = [
            TimeRange {
                min_ts: 0,
                max_ts: 4,
            },
            window,
        ];
        let mut results = [None, None];
        full.scan_latest_multi(second, watermark, &windows, &mut results, &mut scratch)
            .unwrap();
        assert_eq!(
            results.map(|item| item.unwrap().0),
            [row(second, 1), row(second, 9)]
        );
        assert!(full.cached_page.is_none());
    }

    #[test]
    fn candidate_merge_stops_with_the_consumer_and_intersects_in_order() {
        let pulled = std::cell::Cell::new(0);
        let long = (1..=100_000)
            .map(SeriesId)
            .inspect(|_| pulled.set(pulled.get() + 1));
        let other = [SeriesId(1), SeriesId(3)].into_iter();
        let mut ids = merged_candidate_ids(vec![Box::new(long), Box::new(other)], None);
        assert_eq!(ids.next(), Some(SeriesId(1)));
        assert_eq!(ids.next(), Some(SeriesId(2)));
        drop(ids);
        assert!(pulled.get() <= 3, "at most one head beyond the last result");

        let left = [1, 3, 5, 7].into_iter().map(SeriesId);
        let right = [2, 3, 6, 7].into_iter().map(SeriesId);
        let allowed = [2, 3, 4, 6].map(SeriesId);
        let ids = merged_candidate_ids(vec![Box::new(left), Box::new(right)], Some(&allowed));
        assert_eq!(ids.collect::<Vec<_>>(), [2, 3, 6].map(SeriesId));
    }

    /// A view pinning the given part files and catalog entries, like `pin_selected_parts`.
    fn pinned_view(
        fs: &CrashFs,
        (scope, watermark): (ScopeId, ReadWatermark),
        directory: Arc<ReplicaSeriesDirectory>,
        staging: StagingRows,
        l0: &[(&Path, &L0PartMeta)],
        l1: &[(&Path, &SingleScopePartMeta)],
        part_pages: &Arc<PartPagesCache>,
    ) -> SelectedReadView<CrashFs> {
        let pin = |path: &Path| PartHandle::Eager(fs.open(path, Open::READ).expect("pin part"));
        SelectedReadView {
            scope,
            watermark,
            directory,
            staging,
            staging_window: None,
            windows: Vec::new(),
            l0_parts: Arc::new(l0.iter().map(|(_, m)| (m.part_id, (*m).clone())).collect()),
            l1_parts: Arc::new(l1.iter().map(|(_, m)| (m.part_id, (*m).clone())).collect()),
            l0: l0.iter().map(|(path, m)| (m.part_id, pin(path))).collect(),
            l1: l1.iter().map(|(path, m)| (m.part_id, pin(path))).collect(),
            part_pages: Arc::clone(part_pages),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]

        /// Index candidates may only skip work: every read returns what the full scan returns.
        #[test]
        fn label_candidates_return_exactly_the_full_scan_result(
            defs in prop::collection::vec((0u8..3, 0u8..2, any::<bool>()), 1..40),
            rows in prop::collection::vec((0usize..64, 0i64..100, 1u64..8, 0u8..3), 0..160),
            metric in 0u8..3,
            job in prop::option::of(0u8..2),
            bounds in (0i64..100, 0i64..100),
            latest_only in any::<bool>(),
        ) {
            let fs = CrashFs::new();
            let dir = Path::new("/indexed");
            fs.mkdir(dir).expect("directory");
            let (scope, quiet, tablet) = (ScopeId(1), ScopeId(2), TabletId(1));
            let watermark = ReadWatermark::new(Epoch(1), TabletSeq(5));
            let id = |n: usize| SeriesId::encode(SlotId((n % 3) as u16), 1 + n as u64).expect("id");
            let mut directory = ReplicaSeriesDirectory::new(tablet, SlotRange::new(0, 127).unwrap());
            let mut scope_of = Vec::new();
            for (n, &(m, j, other)) in defs.iter().enumerate() {
                let def_scope = if other { quiet } else { scope };
                scope_of.push(def_scope);
                let labels = vec![
                    CanonicalLabel::new("__name__", format!("m{m}")).unwrap(),
                    CanonicalLabel::new("job", format!("j{j}")).unwrap(),
                ];
                let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
                directory
                    .apply_series_def(SeriesDef::new(def_scope, id(n), labels, origin).unwrap())
                    .unwrap();
            }
            let mut l0_rows: BTreeMap<ScopeId, Vec<TimedSample>> = BTreeMap::new();
            let mut l1_rows = Vec::new();
            let mut staging = StagingRows::new();
            for &(n, ts, seq, place) in &rows {
                let n = n % defs.len();
                let row = TimedSample {
                    series_id: id(n),
                    timestamp_ms: ts,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(seq as f64 * 1000.0 + ts as f64),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
                };
                match place {
                    0 => l0_rows.entry(scope_of[n]).or_default().push(row),
                    1 if scope_of[n] == scope => l1_rows.push(row),
                    _ => staging.push_back((scope_of[n], row)),
                }
            }
            let l0_path = dir.join("l0.part");
            let l1_path = dir.join("l1.part");
            let l0_meta = (!l0_rows.is_empty())
                .then(|| write_l0_part_file(&fs, &l0_path, 1, tablet, l0_rows, 1).unwrap());
            let l1_meta = (!l1_rows.is_empty()).then(|| {
                let params = L1PartBuildParams {
                    part_id: 2,
                    level: 1,
                    tablet_id: tablet,
                    scope_id: scope,
                    hash_shard: (0, 0),
                    zstd_level: 1,
                };
                write_l1_part_file(&fs, &l1_path, params, l1_rows).unwrap()
            });
            let directory = Arc::new(directory);
            // Reads share the cache, so later reads use pages an earlier one decoded.
            let part_pages = Arc::new(PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES));
            let l0_pins: Vec<_> = l0_meta.iter().map(|m| (l0_path.as_path(), m)).collect();
            let l1_pins: Vec<_> = l1_meta.iter().map(|m| (l1_path.as_path(), m)).collect();
            let view = || {
                pinned_view(
                    &fs,
                    (scope, watermark),
                    Arc::clone(&directory),
                    staging.clone(),
                    &l0_pins,
                    &l1_pins,
                    &part_pages,
                )
            };
            let windows = [TimeRange { min_ts: bounds.0.min(bounds.1), max_ts: bounds.0.max(bounds.1) }];
            let (metric, job) = (format!("m{metric}"), job.map(|j| format!("j{j}")));
            let read = |candidates: Option<&[SeriesId]>| {
                let mut visited: Visited = Vec::new();
                view()
                    .visit_series_selected(
                        &windows,
                        candidates,
                        |def, out| {
                            let value = |name: &str| {
                                def.canonical_labels
                                    .iter()
                                    .find(|l| l.name == name)
                                    .map(|l| l.value.clone())
                            };
                            if value("__name__").as_ref() == Some(&metric)
                                && job.as_ref().is_none_or(|j| value("job").as_ref() == Some(j))
                            {
                                out.extend_from_slice(&windows);
                            }
                            latest_only
                        },
                        |e| e,
                        |def, rows| {
                            visited.push((def.series_id, rows));
                            Ok(())
                        },
                    )
                    .unwrap();
                visited
            };
            let mut terms = vec![LabelTerm::Require {
                name: b"__name__",
                values: ValueSelector::Exact(metric.as_bytes()),
            }];
            if let Some(job) = &job {
                terms.push(LabelTerm::Require {
                    name: b"job",
                    values: ValueSelector::Exact(job.as_bytes()),
                });
            }
            let candidates = view().label_candidates(&[terms]).expect("restricting terms");
            prop_assert_eq!(read(Some(&candidates)), read(None));
        }
    }

    #[test]
    fn empty_candidates_skip_rows_but_still_check_both_part_indexes() {
        let read = |view: SelectedReadView<CrashFs>| {
            let ids = view
                .window_label_candidates(&[vec![LabelTerm::Require {
                    name: b"__name__",
                    values: ValueSelector::Exact(b"missing"),
                }]])
                .expect("restricted even with aliases");
            assert!(ids.is_empty());
            view.visit_series_selected(
                &[TimeRange::inclusive(5, 30).unwrap()],
                Some(&ids),
                |_, _| panic!("empty candidate selection"),
                std::convert::identity,
                |_, _| panic!("empty candidate visit"),
            )
        };
        STAGED_VISITS.set(0);
        read(selection_snapshot(None)).unwrap();
        assert_eq!(STAGED_VISITS.get(), 0);
        let mut bad_l0 = selection_snapshot(None);
        Arc::make_mut(&mut bad_l0.l0_parts)
            .get_mut(&1)
            .unwrap()
            .magic[0] ^= 1;
        let mut bad_l1 = selection_snapshot(None);
        Arc::make_mut(&mut bad_l1.l1_parts)
            .get_mut(&2)
            .unwrap()
            .sample_count += 1;
        for view in [bad_l0, bad_l1] {
            assert!(matches!(read(view), Err(ContractError::CorruptFormat(_))));
        }
    }

    #[test]
    fn compact_chunks_match_a_full_scan_across_scopes_aliases_and_windows() {
        let fs = CrashFs::new();
        let scope = ScopeId(1);
        let other = ScopeId(2);
        let wm = ReadWatermark::new(Epoch(2), TabletSeq(3));
        let id = |n| SeriesId::encode(SlotId(0), n).unwrap();
        let mut directory = ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 0).unwrap());
        for n in 1..=64 {
            let metric = if n <= 2 { "hit" } else { "other" };
            directory
                .apply_series_def(
                    SeriesDef::new(
                        scope,
                        id(n),
                        vec![CanonicalLabel::new("__name__", metric).unwrap()],
                        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        let directory = Arc::new(directory);
        assert!(directory.has_label_aliases());
        let clause = |value: &'static [u8]| {
            vec![LabelTerm::Require {
                name: b"__name__",
                values: ValueSelector::Exact(value),
            }]
        };
        let ids = directory
            .label_candidates(scope, &[clause(b"miss"), clause(b"hit")])
            .unwrap();
        assert_eq!(ids, [id(1), id(2)]);
        assert!(directory
            .label_candidates(scope, &[clause(b"miss"), vec![]])
            .is_none());

        let mut compact = StagingRows::new();
        let sample = |n, timestamp_ms, epoch, seq, ordinal| TimedSample {
            series_id: id(n),
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(n as f64),
            origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), ordinal),
        };
        for (owner, ts, epoch, seq) in [
            (scope, 10, 1, 1),
            (other, 10, 1, 1),
            (scope, 15, 1, 4),
            (scope, 15, 2, 3),
            (scope, 25, 1, 1),
            (scope, 30, 3, 1),
            (scope, 30, 2, 3),
        ] {
            let batch: Vec<_> = (1..=64).map(|n| sample(n, ts, epoch, seq, 0)).collect();
            compact.extend_batch(owner, &batch);
        }
        // A mixed chunk must still check each row. The visible correction wins.
        compact.push_back((other, sample(1, 30, 2, 3, 2)));
        compact.push_back((scope, sample(1, 15, 2, 3, 1)));
        let full: StagingRows = compact
            .iter()
            .map(|(&s, row)| (s, row.into_owned()))
            .collect();
        let cache = Arc::new(PartPagesCache::new(0));
        for include_left in [true, false] {
            // The planner supplies inclusive millisecond bounds to this layer.
            let windows = [
                TimeRange::inclusive(if include_left { 10 } else { 11 }, 15).unwrap(),
                TimeRange::inclusive(14, 20).unwrap(),
                TimeRange::inclusive(30, 30).unwrap(),
            ];
            let read = |rows: &StagingRows, candidates: Option<&[SeriesId]>, latest| {
                let view = pinned_view(
                    &fs,
                    (scope, wm),
                    directory.clone(),
                    rows.clone(),
                    &[],
                    &[],
                    &cache,
                );
                let mut out = Visited::new();
                STAGED_VISITS.set(0);
                view.visit_series_selected(
                    &windows,
                    candidates,
                    |def, selected| {
                        if def.canonical_labels[0].value == "hit" {
                            selected.extend_from_slice(&windows);
                        }
                        latest
                    },
                    std::convert::identity,
                    |def, samples| {
                        out.push((def.series_id, samples));
                        Ok(())
                    },
                )
                .unwrap();
                (out, STAGED_VISITS.get())
            };
            for latest in [true, false] {
                let (expected, visits) = read(&full, None, latest);
                assert_eq!(visits, 7 * 64 + 2);
                assert_eq!(expected.len(), 2);
                assert_eq!(
                    expected[0].1.contains(&sample(1, 10, 1, 1, 0)),
                    include_left && !latest
                );
                assert!(expected[0].1.contains(&sample(1, 15, 2, 3, 1)));
                assert_eq!(expected[0].1.last(), Some(&sample(1, 30, 2, 3, 0)));
                let (actual, visits) = read(&compact, Some(&ids), latest);
                assert_eq!(actual, expected);
                assert_eq!(visits, (2 + usize::from(include_left)) * 64 + 2);
            }
        }
    }

    #[test]
    fn indexed_selection_keeps_historical_ids_and_emits_only_in_window_committed_rows() {
        check_selection(false);
    }

    #[test]
    fn narrow_selection_skips_cold_builds_and_reuses_hot_postings() {
        check_selection(true);
    }

    fn selection_row(local: u64, timestamp_ms: i64, value: f64, seq: u64) -> TimedSample {
        TimedSample {
            series_id: SeriesId::encode(SlotId(0), local).unwrap(),
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(value),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        }
    }

    fn selection_snapshot(cache: Option<Arc<LabelCache>>) -> SelectedReadView<CrashFs> {
        let [snapshot] = selection_snapshots::<1>(cache);
        snapshot
    }

    fn selection_snapshots<const N: usize>(
        cache: Option<Arc<LabelCache>>,
    ) -> [SelectedReadView<CrashFs>; N] {
        let fs = CrashFs::new();
        let dir = Path::new("/read");
        fs.mkdir(dir).expect("directory");
        let scope = ScopeId(1);
        let quiet = ScopeId(2);
        let tablet = TabletId(1);
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(4));
        let slots = SlotRange::new(0, 127).expect("slots");
        let id = |local| SeriesId::encode(SlotId(0), local).expect("series ID");
        let mut directory = ReplicaSeriesDirectory::with_label_cache(tablet, slots, cache.clone());
        for (series_scope, local, metric) in [
            (scope, 1, "selected"),
            (scope, 2, "selected"),
            (scope, 3, "other"),
            (quiet, 4, "selected"),
        ] {
            directory
                .apply_series_def(
                    SeriesDef::new(
                        series_scope,
                        id(local),
                        vec![CanonicalLabel::new("__name__", metric).expect("label")],
                        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                    )
                    .expect("definition"),
                )
                .expect("register definition");
        }
        let row = selection_row;
        let l0_path = dir.join("l0.part");
        let l1_path = dir.join("l1.part");
        let l0_meta = write_l0_part_file(
            &fs,
            &l0_path,
            1,
            tablet,
            BTreeMap::from([
                (
                    scope,
                    vec![row(1, 5, 5.0, 1), row(1, 20, 20.0, 1), row(3, 5, 9.0, 2)],
                ),
                (quiet, vec![row(4, 5, 12.0, 1)]),
            ]),
            1,
        )
        .expect("write L0");
        let l1_meta = write_l1_part_file(
            &fs,
            &l1_path,
            L1PartBuildParams {
                part_id: 2,
                level: 1,
                tablet_id: tablet,
                scope_id: scope,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            vec![row(2, 30, 30.0, 2)],
        )
        .expect("write L1");

        let directory = test_snapshot(directory, cache.as_deref());
        assert!(directory.has_label_aliases());
        let mut staging = StagingRows::from_iter([(scope, row(1, 5, 50.0, 3))]);
        if cache.is_some() {
            // Counting this disjoint chunk would push a cold lookup past the
            // 16-row margin. The correction after it must keep its row index.
            staging.extend_batch(scope, &vec![row(1, 31, 1.0, 3); 64]);
        }
        staging.push_back((scope, row(2, 30, 31.0, 5)));
        let pages = Arc::new(PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES));
        let snapshots = std::array::from_fn(|_| {
            let mut view = pinned_view(
                &fs,
                (scope, watermark),
                directory.clone(),
                staging.clone(),
                &[(&l0_path, &l0_meta)],
                &[(&l1_path, &l1_meta)],
                &pages,
            );
            view.staging_window = Some(TimeRange::inclusive(5, 30).unwrap());
            view
        });
        fs.unlink(&l0_path).expect("retire L0 after pin");
        fs.unlink(&l1_path).expect("retire L1 after pin");
        snapshots
    }

    fn read_selection(
        snapshot: SelectedReadView<CrashFs>,
        candidates: Option<&[SeriesId]>,
    ) -> Visited {
        let windows = [
            TimeRange::inclusive(5, 5).unwrap(),
            TimeRange::inclusive(30, 30).unwrap(),
        ];
        let mut observed = Vec::new();
        snapshot
            .visit_series_selected(
                &windows,
                candidates,
                |def, selected| {
                    if def.canonical_labels[0].value == "selected" {
                        selected.extend_from_slice(&windows);
                    }
                    false
                },
                std::convert::identity,
                |def, rows| {
                    observed.push((def.series_id, rows));
                    Ok(())
                },
            )
            .expect("read selected snapshot");
        observed
    }

    fn check_selection(paged: bool) {
        let scope = ScopeId(1);
        let id = |local| SeriesId::encode(SlotId(0), local).expect("series ID");
        let row = selection_row;
        let cache = paged.then(|| Arc::new(LabelCache::new(4096)));
        let snapshot = selection_snapshot(cache.clone());
        let terms = || {
            vec![vec![LabelTerm::Require {
                name: b"__name__",
                values: ValueSelector::Exact(b"selected"),
            }]]
        };
        if let Some(cache) = cache {
            assert_eq!(snapshot.window_label_candidates(&terms()), None);
            assert_eq!(cache.stats().misses, 1);
            assert_eq!(cache.stats().hot_bytes, 0);
            // One row beyond the margin retains the ordinary posting build.
            let warm = window_candidates(&snapshot.directory, scope, &terms(), 2, [15].into_iter());
            assert_eq!(warm, Some(vec![id(1), id(2)]));
            assert_eq!(snapshot.window_label_candidates(&terms()), warm);
            assert_eq!(cache.stats().hits, 1);
        }
        assert_eq!(
            read_selection(snapshot, None),
            [
                (id(1), vec![row(1, 5, 50.0, 3)]),
                (id(2), vec![row(2, 30, 30.0, 2)])
            ]
        );
    }

    #[test]
    fn narrow_window_skips_a_broad_eager_posting_across_an_ordinal_rollover() {
        let [baseline, pinned, mut current, mut reference] = selection_snapshots::<4>(None);
        let terms = [vec![LabelTerm::Require {
            name: b"__name__",
            values: ValueSelector::Exact(b"selected"),
        }]];
        let before = read_selection(baseline, None);
        let old_ids = pinned.window_label_candidates(&terms).unwrap();
        assert_eq!(old_ids.len(), 2);
        // Four definitions already exist. The next generation reuses ordinal
        // zero for a late sample at the exact left edge of the first window.
        let next = (1 << 16) + 1;
        let added = selection_row(next, 5, 77.0, 5);
        for local in 5..=next {
            let def = SeriesDef::new(
                current.scope,
                SeriesId::encode(SlotId(0), local).unwrap(),
                vec![CanonicalLabel::new("__name__", "selected").unwrap()],
                added.origin,
            )
            .unwrap();
            current.directory.apply_shared_definition(&def).unwrap();
        }
        current.staging.push_back((current.scope, added.clone()));
        current.watermark = ReadWatermark::new(Epoch(1), TabletSeq(5));
        reference.directory = current.directory.clone();
        reference.staging = current.staging.clone();
        reference.watermark = current.watermark;
        let all = reference.label_candidates(&terms).unwrap();
        assert_eq!(all.len(), next as usize - 2);
        assert_eq!(all.last(), Some(&added.series_id));
        let planned = current.window_label_candidates(&terms);
        assert_eq!(planned, None);
        assert_eq!(pinned.window_label_candidates(&terms), None);
        assert_eq!(read_selection(pinned, Some(&old_ids)), before);
        let expected = read_selection(reference, Some(&all));
        assert_eq!(expected.len(), 3);
        assert_eq!(expected[2], (added.series_id, vec![added]));
        assert_eq!(read_selection(current, planned.as_deref()), expected);
    }

    #[test]
    fn pinned_cold_and_hot_aliases_match_full_scans_after_append() {
        let cache = Arc::new(LabelCache::new(4096));
        let [baseline, cold, hot, mut current, mut reference] =
            selection_snapshots::<5>(Some(cache.clone()));
        let id = |local| SeriesId::encode(SlotId(0), local).unwrap();
        let terms = [vec![LabelTerm::Require {
            name: b"__name__",
            values: ValueSelector::Exact(b"selected"),
        }]];
        let before = read_selection(baseline, None);
        let cold_ids = cold.window_label_candidates(&terms);
        assert_eq!(cold_ids, None);
        assert_eq!(hot.label_candidates(&terms), Some(vec![id(1), id(2)]));

        // Publish a third alias and the staged correction to ID 2 at seq 5.
        // Only the directory, staging and watermark change. Parts stay pinned.
        let added = selection_row(5, 30, 55.0, 5);
        let def = SeriesDef::new(
            current.scope,
            added.series_id,
            vec![CanonicalLabel::new("__name__", "selected").unwrap()],
            added.origin,
        )
        .unwrap();
        current.directory.apply_shared_definition(&def).unwrap();
        current.staging.push_back((current.scope, added.clone()));
        current.watermark = ReadWatermark::new(Epoch(1), TabletSeq(5));
        reference.directory = current.directory.clone();
        reference.staging = current.staging.clone();
        reference.watermark = current.watermark;

        let fresh_cold = reference.window_label_candidates(&terms);
        assert_eq!(fresh_cold, None);
        let fresh = current.label_candidates(&terms).unwrap();
        assert_eq!(fresh, [id(1), id(2), id(5)]);
        let fresh_hot = current.window_label_candidates(&terms);
        assert_eq!(fresh_hot, Some(fresh));
        let hot_ids = hot.window_label_candidates(&terms);
        assert_eq!(hot_ids, Some(vec![id(1), id(2)]));
        assert_eq!(cache.stats().hits, 2);
        assert_eq!(read_selection(cold, cold_ids.as_deref()), before);
        assert_eq!(read_selection(hot, hot_ids.as_deref()), before);

        let after = read_selection(reference, fresh_cold.as_deref());
        assert_eq!(
            after,
            [
                (id(1), vec![selection_row(1, 5, 50.0, 3)]),
                (id(2), vec![selection_row(2, 30, 31.0, 5)]),
                (id(5), vec![added]),
            ]
        );
        assert_eq!(read_selection(current, fresh_hot.as_deref()), after);
    }

    #[test]
    fn lru_eviction_preserves_all_aliases_in_a_pinned_snapshot() {
        let cache = Arc::new(LabelCache::new(4096));
        let [baseline, old, mut current] = selection_snapshots::<3>(Some(cache.clone()));
        let id = |local| SeriesId::encode(SlotId(0), local).unwrap();
        let terms = |metric: &'static [u8]| {
            [vec![LabelTerm::Require {
                name: b"__name__",
                values: ValueSelector::Exact(metric),
            }]]
        };
        let selected = terms(b"selected");
        let other = terms(b"other");
        let expected = read_selection(baseline, None);
        assert_eq!(
            expected,
            [
                (id(1), vec![selection_row(1, 5, 50.0, 3)]),
                (id(2), vec![selection_row(2, 30, 30.0, 2)]),
            ]
        );
        assert_eq!(old.label_candidates(&other), Some(vec![id(3)]));
        assert_eq!(old.label_candidates(&selected), Some(vec![id(1), id(2)]));
        assert_eq!(
            old.window_label_candidates(&selected),
            Some(vec![id(1), id(2)])
        );

        let added = selection_row(5, 30, 55.0, 5);
        let alias = SeriesDef {
            series_id: added.series_id,
            first_origin: added.origin,
            ..old.directory.get(id(1)).unwrap()
        };
        current.directory.apply_shared_definition(&alias).unwrap();
        current.staging.push_back((current.scope, added));
        current.watermark = ReadWatermark::new(Epoch(1), TabletSeq(5));
        let fresh = Some(vec![id(1), id(2), id(5)]);
        assert_eq!(current.label_candidates(&selected), fresh);

        // Three postings fit, four do not. Touch the first insertion so LRU
        // must evict old "selected" instead. Both versions remain pinned.
        assert_eq!(old.window_label_candidates(&other), Some(vec![id(3)]));
        let before = cache.stats();
        assert_eq!((before.hits, before.evictions), (2, 0));
        assert_eq!(current.label_candidates(&other), Some(vec![id(3)]));
        assert_eq!(cache.stats().evictions, before.evictions + 1);
        assert_eq!(current.window_label_candidates(&selected), fresh);
        let evicted = cache.stats();
        let ids = old.window_label_candidates(&selected);
        assert_eq!(ids, None);
        let after = cache.stats();
        assert_eq!(after.misses, evicted.misses + 1);
        assert_eq!(after.inspected_definitions, evicted.inspected_definitions);
        assert_eq!(read_selection(old, ids.as_deref()), expected);
    }

    #[test]
    fn mixed_epoch_l0_page_checks_each_sequence_even_when_the_max_origin_is_visible() {
        let fs = CrashFs::new();
        let path = Path::new("/mixed-l0.part");
        let scope = ScopeId(1);
        let tablet = TabletId(1);
        let id = SeriesId::encode(SlotId(0), 1).unwrap();
        let mut directory = ReplicaSeriesDirectory::new(tablet, SlotRange::new(0, 127).unwrap());
        let def = SeriesDef::new(
            scope,
            id,
            vec![CanonicalLabel::new("__name__", "gauge").unwrap()],
            OriginSeq::new(Epoch(1), TabletSeq(1), 0),
        )
        .unwrap();
        directory.apply_series_def(def).unwrap();
        let row = |epoch, seq, ts| TimedSample {
            series_id: id,
            timestamp_ms: ts,
            start_timestamp_ms: 0,
            value: SampleValue::Float(ts as f64),
            origin: OriginSeq::new(Epoch(epoch), TabletSeq(seq), 0),
        };
        let visible = row(2, 1, 100);
        let hidden = row(1, 2, 200);
        let meta = write_l0_part_file(
            &fs,
            path,
            1,
            tablet,
            BTreeMap::from([(scope, vec![visible.clone(), hidden])]),
            1,
        )
        .unwrap();
        let wm = ReadWatermark::new(Epoch(2), TabletSeq(1));
        let view = pinned_view(
            &fs,
            (scope, wm),
            Arc::new(directory),
            StagingRows::new(),
            &[(path, &meta)],
            &[],
            &Arc::new(PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES)),
        );
        let window = TimeRange::inclusive(100, 200).unwrap();
        let mut rows = Vec::new();
        view.visit_series(
            &[window],
            |_, selected| selected.push(window),
            std::convert::identity,
            |_, samples| {
                rows.extend(samples);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(rows, [visible]);
    }

    #[test]
    fn latest_breaks_exact_ties_in_full_scan_order_across_storage_layers() {
        let fs = CrashFs::new();
        let (tablet, scope) = (TabletId(1), ScopeId(1));
        let id = SeriesId::encode(SlotId(0), 1).unwrap();
        let row = |timestamp_ms, value, seq| TimedSample {
            series_id: id,
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(value),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        };
        let mut directory = ReplicaSeriesDirectory::new(tablet, SlotRange::new(0, 127).unwrap());
        directory
            .apply_series_def(
                SeriesDef::new(
                    scope,
                    id,
                    vec![CanonicalLabel::new("__name__", "gauge").unwrap()],
                    OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                )
                .unwrap(),
            )
            .unwrap();
        let directory = Arc::new(directory);
        let l1_path = Path::new("/ties-l1.part");
        let l1 = write_l1_part_file(
            &fs,
            l1_path,
            L1PartBuildParams {
                part_id: 1,
                level: 1,
                tablet_id: tablet,
                scope_id: scope,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            vec![
                row(10, 1.0, 1),
                row(10, 2.0, 1),
                row(20, 3.0, 1),
                row(30, 4.0, 1),
                row(40, 5.0, 2),
            ],
        )
        .unwrap();
        let l0_path = Path::new("/ties-l0.part");
        let l0 = write_l0_part_file(
            &fs,
            l0_path,
            2,
            tablet,
            BTreeMap::from([(
                scope,
                vec![row(20, 6.0, 1), row(20, 7.0, 1), row(30, 8.0, 1)],
            )]),
            1,
        )
        .unwrap();
        let staging = StagingRows::from_iter([(scope, row(30, 9.0, 1)), (scope, row(40, 10.0, 1))]);
        let cache = Arc::new(PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES));
        let read = |windows: &[TimeRange], latest| {
            let view = pinned_view(
                &fs,
                (scope, ReadWatermark::new(Epoch(1), TabletSeq(2))),
                directory.clone(),
                staging.clone(),
                &[(l0_path, &l0)],
                &[(l1_path, &l1)],
                &cache,
            );
            let mut found = Vec::new();
            view.visit_series_selected(
                windows,
                None,
                |_, out| {
                    out.extend_from_slice(windows);
                    latest
                },
                |e| e,
                |_, rows| {
                    found.extend(rows);
                    Ok(())
                },
            )
            .unwrap();
            found
        };
        let windows = [10, 20, 30, 40].map(|ts| TimeRange::inclusive(ts, ts).unwrap());
        let full = read(&windows, false);
        // Last L1 row, last L0 row over L1, staging over both, newer origin over staging.
        assert_eq!(
            full,
            [
                row(10, 2.0, 1),
                row(20, 7.0, 1),
                row(30, 9.0, 1),
                row(40, 5.0, 2)
            ]
        );
        assert_eq!(read(&windows, true), full);
        for (window, winner) in windows.iter().zip(&full) {
            assert_eq!(
                read(std::slice::from_ref(window), true),
                std::slice::from_ref(winner)
            );
        }
    }

    #[test]
    fn latest_only_pushdown_returns_single_newest_lww_sample_and_handles_multi_window() {
        let fs = CrashFs::new();
        let dir = Path::new("/read-latest");
        fs.mkdir(dir).expect("directory");
        let scope = ScopeId(1);
        let tablet = TabletId(1);
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(10));
        let slots = SlotRange::new(0, 127).expect("slots");
        let id = |local| SeriesId::encode(SlotId(0), local).expect("series ID");
        let mut directory = ReplicaSeriesDirectory::new(tablet, slots);
        for local in [1u64, 2] {
            directory
                .apply_series_def(
                    SeriesDef::new(
                        scope,
                        id(local),
                        vec![CanonicalLabel::new("__name__", "gauge").expect("label")],
                        OriginSeq::new(Epoch(1), TabletSeq(1), 0),
                    )
                    .expect("definition"),
                )
                .expect("register");
        }
        let row = |local, ts, val, seq| TimedSample {
            series_id: id(local),
            timestamp_ms: ts,
            start_timestamp_ms: 0,
            value: SampleValue::Float(val),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        };
        let l1_old = dir.join("l1_old.part");
        let l0_new = dir.join("l0_new.part");
        let l1_meta = write_l1_part_file(
            &fs,
            &l1_old,
            L1PartBuildParams {
                part_id: 1,
                level: 1,
                tablet_id: tablet,
                scope_id: scope,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            vec![
                row(1, 100, 1.0, 1),
                row(1, 200, 2.0, 2),
                row(2, 100, 10.0, 1),
                row(2, 300, 30.0, 2),
            ],
        )
        .expect("write L1");
        let l0_meta = write_l0_part_file(
            &fs,
            &l0_new,
            2,
            tablet,
            BTreeMap::from([(
                scope,
                vec![
                    row(1, 200, 2.5, 4),
                    row(1, 300, 3.0, 5),
                    row(2, 300, 35.0, 6),
                ],
            )]),
            2,
        )
        .expect("write L0");

        let part_pages = Arc::new(PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES));
        let make_view = || {
            pinned_view(
                &fs,
                (scope, watermark),
                Arc::new(directory.clone()),
                StagingRows::from_iter([
                    (scope, row(1, 300, 3.9, 7)),  // LWW tie at 300 beats L0 seq 5
                    (scope, row(1, 300, 9.9, 11)), // Above watermark — invisible!
                ]),
                &[(&l0_new, &l0_meta)],
                &[(&l1_old, &l1_meta)],
                &part_pages,
            )
        };

        // Single-window latest-only: must return ONLY ts=300 with exact LWW winners.
        let single_win = [TimeRange {
            min_ts: 0,
            max_ts: 300,
        }];
        let mut single_obs = Vec::new();
        make_view()
            .visit_series_selected(
                &single_win,
                None,
                |_, out| {
                    out.extend_from_slice(&single_win);
                    true
                },
                |e| e,
                |def, rows| {
                    single_obs.push((def.series_id, rows));
                    Ok(())
                },
            )
            .expect("latest single");
        assert_eq!(
            single_obs,
            [
                (id(1), vec![row(1, 300, 3.9, 7)]),
                (id(2), vec![row(2, 300, 35.0, 6)]),
            ]
        );

        // Multi-window latest-only (e.g. `gauge - gauge offset 100ms`): returns latest per window!
        let multi_win = [
            TimeRange {
                min_ts: 0,
                max_ts: 200,
            },
            TimeRange {
                min_ts: 100,
                max_ts: 300,
            },
        ];
        let mut multi_obs = Vec::new();
        make_view()
            .visit_series_selected(
                &multi_win,
                None,
                |_, out| {
                    out.extend_from_slice(&multi_win);
                    true
                },
                |e| e,
                |def, rows| {
                    multi_obs.push((def.series_id, rows));
                    Ok(())
                },
            )
            .expect("latest multi");
        assert_eq!(
            multi_obs,
            [
                (id(1), vec![row(1, 200, 2.5, 4), row(1, 300, 3.9, 7)]),
                (id(2), vec![row(2, 100, 10.0, 1), row(2, 300, 35.0, 6)]),
            ]
        );
    }

    #[test]
    fn selected_read_stop_aborts_all_miss_scan_within_256_candidates() {
        let fs = CrashFs::new();
        let scope = ScopeId(1);
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(2000));
        let mut directory =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        let mut staged = Vec::new();
        for i in 1..=1024u64 {
            let sid = SeriesId::encode(SlotId(0), i).unwrap();
            directory
                .apply_series_def(
                    SeriesDef::new(
                        scope,
                        sid,
                        vec![
                            CanonicalLabel::new("__name__", "miss_metric").unwrap(),
                            CanonicalLabel::new("id", i.to_string()).unwrap(),
                        ],
                        OriginSeq::new(Epoch(1), TabletSeq(i), 0),
                    )
                    .unwrap(),
                )
                .unwrap();
            staged.push((
                scope,
                TimedSample {
                    series_id: sid,
                    timestamp_ms: 100,
                    start_timestamp_ms: 0,
                    value: SampleValue::Float(i as f64),
                    origin: OriginSeq::new(Epoch(1), TabletSeq(i), 0),
                },
            ));
        }
        let part_pages = Arc::new(PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES));
        let view = pinned_view(
            &fs,
            (scope, watermark),
            Arc::new(directory),
            StagingRows::from_iter(staged),
            &[],
            &[],
            &part_pages,
        );
        let checked = std::cell::Cell::new(0usize);
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let err = view
            .visit_series_selected_with_stop(
                &[TimeRange {
                    min_ts: 0,
                    max_ts: 200,
                }],
                None,
                |_, _out| {
                    // All-miss matcher: flips cancel after first candidate check.
                    let n = checked.get() + 1;
                    checked.set(n);
                    if n == 1 {
                        cancelled.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    false
                },
                || {
                    cancelled
                        .load(std::sync::atomic::Ordering::Relaxed)
                        .then_some("cancelled")
                },
                |_| "storage",
                |_, _| Ok(()),
            )
            .unwrap_err();
        assert_eq!(err, "cancelled");
        assert!(
            checked.get() <= 256,
            "expected all-miss scan to stop within 256 candidates, checked {}",
            checked.get()
        );
    }

    #[test]
    fn selected_read_stop_aborts_l1_all_miss_time_index_scan() {
        let fs = CrashFs::new();
        let path = Path::new("/w3-l1-time-miss.part");
        let scope = ScopeId(1);
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(1));
        let mut directory =
            ReplicaSeriesDirectory::new(TabletId(1), SlotRange::new(0, 127).unwrap());
        let mut samples = Vec::with_capacity(8192);
        let origin = OriginSeq::new(Epoch(1), TabletSeq(1), 0);
        for i in 1..=8192u64 {
            let sid = SeriesId::encode(SlotId(0), i).unwrap();
            directory
                .apply_series_def(
                    SeriesDef::new(
                        scope,
                        sid,
                        vec![
                            CanonicalLabel::new("__name__", "gap").unwrap(),
                            CanonicalLabel::new("id", i.to_string()).unwrap(),
                        ],
                        origin,
                    )
                    .unwrap(),
                )
                .unwrap();
            samples.push(TimedSample {
                series_id: sid,
                timestamp_ms: if i % 2 == 0 { 200 } else { 0 },
                start_timestamp_ms: 0,
                value: SampleValue::Float(1.0),
                origin,
            });
        }
        let part = write_l1_part_file(
            &fs,
            path,
            L1PartBuildParams {
                part_id: 1,
                level: 1,
                tablet_id: TabletId(1),
                scope_id: scope,
                hash_shard: (0, 0),
                zstd_level: 1,
            },
            samples,
        )
        .unwrap();
        let cache = Arc::new(PartPagesCache::new(DEFAULT_PART_PAGES_CACHE_BYTES));
        let view = pinned_view(
            &fs,
            (scope, watermark),
            Arc::new(directory),
            StagingRows::new(),
            &[],
            &[(path, &part)],
            &cache,
        );
        INDEX_BOUNDS_VISITS.set(0);
        let result = view.visit_series_selected_with_stop(
            &[TimeRange {
                min_ts: 100,
                max_ts: 100,
            }],
            None,
            |_, _| panic!("time gap should yield no candidates"),
            || (INDEX_BOUNDS_VISITS.get() >= 1).then_some("cancelled"),
            |_| "storage",
            |_, _| panic!("no series expected"),
        );
        assert_eq!(result, Err("cancelled"));
        assert!(
            INDEX_BOUNDS_VISITS.get() <= 512,
            "expected all-miss L1 time-index scan to stop within 512 bounds, scanned {}",
            INDEX_BOUNDS_VISITS.get()
        );
    }
}

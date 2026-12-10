// SPDX-License-Identifier: Apache-2.0

//! Snapshot a selected read without cloning the series directory or opening
//! unrelated parts. Discover candidate IDs from the time indexes, then apply
//! the caller's matchers before decoding their sample pages.

use super::*;
use crate::l0_part::{L0DecodedSectionIndex, L0SectionSummary};
use hourwing_tablet_contract::parts::SeriesTimeBounds;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

mod inspection;
pub use inspection::InspectionRead;

pub struct SelectedReadView<F: Fs> {
    scope: ScopeId,
    watermark: ReadWatermark,
    directory: Arc<ReplicaSeriesDirectory>,
    staging: StagingRows,
    l0: Vec<F::File>,
    l1: Vec<F::File>,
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
        let open = |name| {
            self.fs
                .open(&self.root.join(name), Open::READ)
                .map_err(|e| ContractError::StorageIo(format!("open selected read part: {e}")))
        };
        let mut l0 = Vec::new();
        let mut l1 = Vec::new();
        if read {
            for part in state.l0_parts.values() {
                if part.section_for_scope(scope).is_some_and(|s| {
                    overlaps(windows, s.section_time_range)
                        && !index_suffices(
                            s.section_time_range,
                            s.min_origin,
                            s.max_origin,
                            watermark,
                        )
                }) {
                    l0.push(open(l0_part_filename(part.part_id))?);
                }
            }
            for part in state.l1_parts.values() {
                if part.scope_id == scope
                    && overlaps(windows, part.time_window)
                    && !index_suffices(
                        part.time_window,
                        part.min_origin,
                        part.max_origin,
                        watermark,
                    )
                {
                    l1.push(open(l1_part_filename(part.part_id))?);
                }
            }
        }
        Ok(SelectedReadView {
            scope,
            watermark,
            directory: Arc::clone(&state.directory),
            staging: if read {
                state.staging_samples.clone()
            } else {
                StagingRows::new()
            },
            l0,
            l1,
        })
    }
}

fn overlaps(windows: &[TimeRange], range: TimeRange) -> bool {
    windows
        .iter()
        .any(|window| window.intersect(range).is_some())
}

fn candidate_ids<'a>(
    bounds: &'a [SeriesTimeBounds],
    windows: &'a [TimeRange],
) -> impl Iterator<Item = SeriesId> + 'a {
    bounds
        .iter()
        .filter_map(|bound| overlaps(windows, bound.time_range).then_some(bound.series_id))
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

impl<F: Fs> SelectedReadView<F> {
    pub fn has_label_aliases(&self) -> bool {
        self.directory.has_label_aliases()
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
    pub fn visit_series_selected<E>(
        self,
        windows: &[TimeRange],
        select: impl Fn(&SeriesDef, &mut Vec<TimeRange>) -> bool,
        storage_error: impl Fn(ContractError) -> E,
        mut visit: impl FnMut(&SeriesDef, Vec<TimedSample>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        let mut l0 = Vec::new();
        for file in self.l0 {
            let reader = L0PartReader::open(file).map_err(&storage_error)?;
            if let Some(section) = reader.summary_for_scope(self.scope).copied() {
                let index = reader
                    .read_section_index(self.scope)
                    .map_err(&storage_error)?
                    .ok_or(ContractError::CorruptFormat(
                        "missing selected L0 section index",
                    ))
                    .map_err(&storage_error)?;
                l0.push(L0SeriesCursor::new(reader, section, index, self.watermark));
            }
        }
        // Scan newest parts first so latest-only instant reads can skip older parts/pages.
        l0.sort_unstable_by(|a, b| {
            b.section
                .section_time_range
                .max_ts
                .cmp(&a.section.section_time_range.max_ts)
        });
        let mut l1 = self
            .l1
            .into_iter()
            .map(|file| {
                L1PartReader::open(file).map(|reader| L1SeriesCursor::new(reader, self.watermark))
            })
            .collect::<Result<Vec<_>>>()
            .map_err(&storage_error)?;
        l1.sort_unstable_by(|a, b| {
            b.reader
                .meta()
                .time_window
                .max_ts
                .cmp(&a.reader.meta().time_window.max_ts)
        });

        // Staging is in WAL order. Group borrowed in-window rows by ID first without cloning
        // `SeriesDef` from the compacted directory per sample row; matcher checks run once per ID.
        let mut staging: BTreeMap<SeriesId, Vec<&TimedSample>> = BTreeMap::new();
        for (scope, sample) in self.staging.iter() {
            if *scope != self.scope
                || !sample.origin.is_visible_at(self.watermark)
                || !contains(windows, sample.timestamp_ms)
            {
                continue;
            }
            staging.entry(sample.series_id).or_default().push(sample);
        }

        // Collect all candidate IDs in strictly ascending order across parts and staging so
        // each L0/L1 page cursor advances monotonically and decompresses each page at most once.
        let mut sources: Vec<Box<dyn Iterator<Item = SeriesId> + '_>> = Vec::new();
        for cursor in &l0 {
            sources.push(Box::new(candidate_ids(
                &cursor.index.series_time_bounds,
                windows,
            )));
        }
        for cursor in &l1 {
            sources.push(Box::new(candidate_ids(
                &cursor.reader.meta().series_time_bounds,
                windows,
            )));
        }
        sources.push(Box::new(staging.keys().copied()));
        let mut heap: BinaryHeap<Reverse<(SeriesId, usize)>> = sources
            .iter_mut()
            .enumerate()
            .filter_map(|(number, ids)| ids.next().map(|id| Reverse((id, number))))
            .collect();
        let mut previous = None;
        let mut candidate_order = Vec::new();
        while let Some(Reverse((id, source))) = heap.pop() {
            if let Some(next) = sources[source].next() {
                heap.push(Reverse((next, source)));
            }
            if previous.replace(id) == Some(id) {
                continue;
            }
            candidate_order.push(id);
        }
        drop(heap);
        drop(sources);

        let mut selected = Vec::new();
        let mut best_multi: Vec<Option<TimedSample>> = Vec::new();
        for id in candidate_order {
            let Some(def) = visible_def(&self.directory, self.scope, self.watermark, id) else {
                continue;
            };
            selected.clear();
            let latest_only = select(&def, &mut selected);
            if selected.is_empty() {
                continue;
            }
            if latest_only && selected.len() == 1 {
                let win = selected[0];
                let mut best: Option<TimedSample> = None;
                if let Some(staged) = staging.get(&id) {
                    for row in staged {
                        if win.min_ts <= row.timestamp_ms && row.timestamp_ms <= win.max_ts {
                            consider_latest(&mut best, row);
                        }
                    }
                }
                for cursor in &mut l0 {
                    cursor
                        .scan_latest_single(id, self.watermark, win, &mut best)
                        .map_err(&storage_error)?;
                }
                for cursor in &mut l1 {
                    cursor
                        .scan_latest_single(id, self.watermark, win, &mut best)
                        .map_err(&storage_error)?;
                }
                if let Some(row) = best {
                    visit(&def, vec![row])?;
                }
            } else if latest_only {
                best_multi.clear();
                best_multi.resize(selected.len(), None);
                if let Some(staged) = staging.get(&id) {
                    for row in staged {
                        consider_latest_multi(&mut best_multi, &selected, row);
                    }
                }
                for cursor in &mut l0 {
                    cursor
                        .scan_latest_multi(id, self.watermark, &selected, &mut best_multi)
                        .map_err(&storage_error)?;
                }
                for cursor in &mut l1 {
                    cursor
                        .scan_latest_multi(id, self.watermark, &selected, &mut best_multi)
                        .map_err(&storage_error)?;
                }
                let mut dedup: BTreeMap<i64, TimedSample> = BTreeMap::new();
                for slot in best_multi.iter_mut().filter_map(Option::take) {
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
                let mut rows = BTreeMap::new();
                for cursor in &mut l1 {
                    cursor
                        .append_series(id, self.watermark, &selected, &mut rows)
                        .map_err(&storage_error)?;
                }
                for cursor in &mut l0 {
                    cursor
                        .append_series(id, self.watermark, &selected, &mut rows)
                        .map_err(&storage_error)?;
                }
                if let Some(staged) = staging.get(&id) {
                    for row in staged {
                        if contains(&selected, row.timestamp_ms) {
                            upsert_lww(&mut rows, (**row).clone());
                        }
                    }
                }
                if !rows.is_empty() {
                    visit(&def, rows.into_values().collect())?;
                }
            }
        }
        Ok(())
    }
}

#[inline]
fn consider_latest(best: &mut Option<TimedSample>, row: &TimedSample) {
    match best {
        None => *best = Some(row.clone()),
        Some(cur) => {
            if row.timestamp_ms > cur.timestamp_ms
                || (row.timestamp_ms == cur.timestamp_ms && row.origin > cur.origin)
            {
                *cur = row.clone();
            }
        }
    }
}

fn consider_latest_multi(
    slots: &mut [Option<TimedSample>],
    windows: &[TimeRange],
    row: &TimedSample,
) {
    for (slot, win) in slots.iter_mut().zip(windows.iter()) {
        if win.min_ts <= row.timestamp_ms && row.timestamp_ms <= win.max_ts {
            consider_latest(slot, row);
        }
    }
}

struct L1SeriesCursor<Fl: File> {
    reader: L1PartReader<Fl>,
    whole_visible: bool,
    page_hint: usize,
    cached_page: Option<(usize, Vec<TimedSample>)>,
    scratch: Vec<u8>,
}

impl<Fl: File> L1SeriesCursor<Fl> {
    fn new(reader: L1PartReader<Fl>, watermark: ReadWatermark) -> Self {
        let whole_visible = reader.meta().is_fully_visible_at(watermark);
        Self {
            reader,
            whole_visible,
            page_hint: 0,
            cached_page: None,
            scratch: Vec::new(),
        }
    }

    fn append_series(
        &mut self,
        series_id: SeriesId,
        watermark: ReadWatermark,
        selected: &[TimeRange],
        rows: &mut BTreeMap<(SeriesId, i64), TimedSample>,
    ) -> Result<()> {
        if !self.reader.may_contain_series_shard(series_id)
            || !overlaps(selected, self.reader.meta().time_window)
            || !self.reader.meta().series_bitmap.contains(series_id)
        {
            return Ok(());
        }
        if let Ok(pos) = self
            .reader
            .meta()
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            if !overlaps(
                selected,
                self.reader.meta().series_time_bounds[pos].time_range,
            ) {
                return Ok(());
            }
        }
        let page_count = self.reader.pages().len();
        while self.page_hint < page_count
            && self.reader.pages()[self.page_hint].last_sid < series_id
        {
            self.page_hint += 1;
        }
        for idx in self.page_hint..page_count {
            let page = self.reader.pages()[idx];
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page_overlaps_any(&page, selected) {
                continue;
            }
            let page_visible = self.whole_visible || page.is_fully_visible_at(watermark);
            let need_decode = self
                .cached_page
                .as_ref()
                .is_none_or(|&(cached_idx, _)| cached_idx != idx);
            if need_decode {
                let decoded = self.reader.read_page(&page, &mut self.scratch)?;
                self.cached_page = Some((idx, decoded));
            }
            if let Some((_, decoded)) = &self.cached_page {
                let start = decoded.partition_point(|s| s.series_id < series_id);
                for s in &decoded[start..] {
                    if s.series_id != series_id {
                        break;
                    }
                    if contains(selected, s.timestamp_ms)
                        && (page_visible || s.origin.is_visible_at(watermark))
                    {
                        upsert_lww(rows, s.clone());
                    }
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
        best: &mut Option<TimedSample>,
    ) -> Result<()> {
        let meta_window = self.reader.meta().time_window;
        if meta_window.intersect(win).is_none() {
            return Ok(());
        }
        if let Some(cur) = best.as_ref() {
            if meta_window.max_ts < cur.timestamp_ms {
                return Ok(());
            }
        }
        if !self.reader.may_contain_series_shard(series_id)
            || !self.reader.meta().series_bitmap.contains(series_id)
        {
            return Ok(());
        }
        if let Ok(pos) = self
            .reader
            .meta()
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            let bounds = self.reader.meta().series_time_bounds[pos].time_range;
            if bounds.intersect(win).is_none() {
                return Ok(());
            }
            if let Some(cur) = best.as_ref() {
                if bounds.max_ts < cur.timestamp_ms {
                    return Ok(());
                }
            }
        }
        let page_count = self.reader.pages().len();
        while self.page_hint < page_count
            && self.reader.pages()[self.page_hint].last_sid < series_id
        {
            self.page_hint += 1;
        }
        for idx in self.page_hint..page_count {
            let page = self.reader.pages()[idx];
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page.overlaps_time(win) {
                continue;
            }
            if let Some(cur) = best.as_ref() {
                if page.max_ts < cur.timestamp_ms {
                    continue;
                }
            }
            let page_visible = self.whole_visible || page.is_fully_visible_at(watermark);
            let need_decode = self
                .cached_page
                .as_ref()
                .is_none_or(|&(cached_idx, _)| cached_idx != idx);
            if need_decode {
                let decoded = self.reader.read_page(&page, &mut self.scratch)?;
                self.cached_page = Some((idx, decoded));
            }
            if let Some((_, decoded)) = &self.cached_page {
                let start = decoded.partition_point(|s| s.series_id < series_id);
                for s in &decoded[start..] {
                    if s.series_id != series_id {
                        break;
                    }
                    if win.min_ts <= s.timestamp_ms
                        && s.timestamp_ms <= win.max_ts
                        && (page_visible || s.origin.is_visible_at(watermark))
                    {
                        consider_latest(best, s);
                    }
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
        slots: &mut [Option<TimedSample>],
    ) -> Result<()> {
        if !self.reader.may_contain_series_shard(series_id)
            || !overlaps(selected, self.reader.meta().time_window)
            || !self.reader.meta().series_bitmap.contains(series_id)
        {
            return Ok(());
        }
        if let Ok(pos) = self
            .reader
            .meta()
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            if !overlaps(
                selected,
                self.reader.meta().series_time_bounds[pos].time_range,
            ) {
                return Ok(());
            }
        }
        let page_count = self.reader.pages().len();
        while self.page_hint < page_count
            && self.reader.pages()[self.page_hint].last_sid < series_id
        {
            self.page_hint += 1;
        }
        for idx in self.page_hint..page_count {
            let page = self.reader.pages()[idx];
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page_overlaps_any(&page, selected) {
                continue;
            }
            let page_visible = self.whole_visible || page.is_fully_visible_at(watermark);
            let need_decode = self
                .cached_page
                .as_ref()
                .is_none_or(|&(cached_idx, _)| cached_idx != idx);
            if need_decode {
                let decoded = self.reader.read_page(&page, &mut self.scratch)?;
                self.cached_page = Some((idx, decoded));
            }
            if let Some((_, decoded)) = &self.cached_page {
                let start = decoded.partition_point(|s| s.series_id < series_id);
                for s in &decoded[start..] {
                    if s.series_id != series_id {
                        break;
                    }
                    if page_visible || s.origin.is_visible_at(watermark) {
                        consider_latest_multi(slots, selected, s);
                    }
                }
            }
        }
        Ok(())
    }
}

struct L0SeriesCursor<Fl: File> {
    reader: L0PartReader<Fl>,
    section: L0SectionSummary,
    index: L0DecodedSectionIndex,
    whole_visible: bool,
    page_hint: usize,
    cached_page: Option<(usize, Vec<TimedSample>)>,
    scratch: Vec<u8>,
}

impl<Fl: File> L0SeriesCursor<Fl> {
    fn new(
        reader: L0PartReader<Fl>,
        section: L0SectionSummary,
        index: L0DecodedSectionIndex,
        watermark: ReadWatermark,
    ) -> Self {
        let whole_visible = section.is_fully_visible_at(watermark);
        Self {
            reader,
            section,
            index,
            whole_visible,
            page_hint: 0,
            cached_page: None,
            scratch: Vec::new(),
        }
    }

    fn append_series(
        &mut self,
        series_id: SeriesId,
        watermark: ReadWatermark,
        selected: &[TimeRange],
        rows: &mut BTreeMap<(SeriesId, i64), TimedSample>,
    ) -> Result<()> {
        if !overlaps(selected, self.section.section_time_range)
            || !self.index.series_bitmap.contains(series_id)
        {
            return Ok(());
        }
        if let Ok(pos) = self
            .index
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            if !overlaps(selected, self.index.series_time_bounds[pos].time_range) {
                return Ok(());
            }
        }
        let page_count = self.index.pages.len();
        while self.page_hint < page_count && self.index.pages[self.page_hint].last_sid < series_id {
            self.page_hint += 1;
        }
        for idx in self.page_hint..page_count {
            let page = self.index.pages[idx];
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page_overlaps_any(&page, selected) {
                continue;
            }
            let page_visible = self.whole_visible || page.is_fully_visible_at(watermark);
            let need_decode = self
                .cached_page
                .as_ref()
                .is_none_or(|&(cached_idx, _)| cached_idx != idx);
            if need_decode {
                let decoded = self
                    .reader
                    .read_page(&self.section, &page, &mut self.scratch)?;
                self.cached_page = Some((idx, decoded));
            }
            if let Some((_, decoded)) = &self.cached_page {
                let start = decoded.partition_point(|s| s.series_id < series_id);
                for s in &decoded[start..] {
                    if s.series_id != series_id {
                        break;
                    }
                    if contains(selected, s.timestamp_ms)
                        && (page_visible || s.origin.is_visible_at(watermark))
                    {
                        upsert_lww(rows, s.clone());
                    }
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
        best: &mut Option<TimedSample>,
    ) -> Result<()> {
        let sec_range = self.section.section_time_range;
        if sec_range.intersect(win).is_none() {
            return Ok(());
        }
        if let Some(cur) = best.as_ref() {
            if sec_range.max_ts < cur.timestamp_ms {
                return Ok(());
            }
        }
        if !self.index.series_bitmap.contains(series_id) {
            return Ok(());
        }
        if let Ok(pos) = self
            .index
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            let bounds = self.index.series_time_bounds[pos].time_range;
            if bounds.intersect(win).is_none() {
                return Ok(());
            }
            if let Some(cur) = best.as_ref() {
                if bounds.max_ts < cur.timestamp_ms {
                    return Ok(());
                }
            }
        }
        let page_count = self.index.pages.len();
        while self.page_hint < page_count && self.index.pages[self.page_hint].last_sid < series_id {
            self.page_hint += 1;
        }
        for idx in self.page_hint..page_count {
            let page = self.index.pages[idx];
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page.overlaps_time(win) {
                continue;
            }
            if let Some(cur) = best.as_ref() {
                if page.max_ts < cur.timestamp_ms {
                    continue;
                }
            }
            let page_visible = self.whole_visible || page.is_fully_visible_at(watermark);
            let need_decode = self
                .cached_page
                .as_ref()
                .is_none_or(|&(cached_idx, _)| cached_idx != idx);
            if need_decode {
                let decoded = self
                    .reader
                    .read_page(&self.section, &page, &mut self.scratch)?;
                self.cached_page = Some((idx, decoded));
            }
            if let Some((_, decoded)) = &self.cached_page {
                let start = decoded.partition_point(|s| s.series_id < series_id);
                for s in &decoded[start..] {
                    if s.series_id != series_id {
                        break;
                    }
                    if win.min_ts <= s.timestamp_ms
                        && s.timestamp_ms <= win.max_ts
                        && (page_visible || s.origin.is_visible_at(watermark))
                    {
                        consider_latest(best, s);
                    }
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
        slots: &mut [Option<TimedSample>],
    ) -> Result<()> {
        if !overlaps(selected, self.section.section_time_range)
            || !self.index.series_bitmap.contains(series_id)
        {
            return Ok(());
        }
        if let Ok(pos) = self
            .index
            .series_time_bounds
            .binary_search_by_key(&series_id, |b| b.series_id)
        {
            if !overlaps(selected, self.index.series_time_bounds[pos].time_range) {
                return Ok(());
            }
        }
        let page_count = self.index.pages.len();
        while self.page_hint < page_count && self.index.pages[self.page_hint].last_sid < series_id {
            self.page_hint += 1;
        }
        for idx in self.page_hint..page_count {
            let page = self.index.pages[idx];
            if page.first_sid > series_id {
                break;
            }
            if !page.contains_sid(series_id) || !page_overlaps_any(&page, selected) {
                continue;
            }
            let page_visible = self.whole_visible || page.is_fully_visible_at(watermark);
            let need_decode = self
                .cached_page
                .as_ref()
                .is_none_or(|&(cached_idx, _)| cached_idx != idx);
            if need_decode {
                let decoded = self
                    .reader
                    .read_page(&self.section, &page, &mut self.scratch)?;
                self.cached_page = Some((idx, decoded));
            }
            if let Some((_, decoded)) = &self.cached_page {
                let start = decoded.partition_point(|s| s.series_id < series_id);
                for s in &decoded[start..] {
                    if s.series_id != series_id {
                        break;
                    }
                    if page_visible || s.origin.is_visible_at(watermark) {
                        consider_latest_multi(slots, selected, s);
                    }
                }
            }
        }
        Ok(())
    }
}

fn page_overlaps_any(page: &crate::codec::PageIndexEntry, windows: &[TimeRange]) -> bool {
    windows.iter().any(|&range| page.overlaps_time(range))
}

fn contains(windows: &[TimeRange], timestamp: i64) -> bool {
    windows
        .iter()
        .any(|window| window.min_ts <= timestamp && timestamp <= window.max_ts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::CrashFs;
    use hourwing_tablet_contract::{SampleValue, SlotRange};

    #[test]
    fn indexed_selection_keeps_historical_ids_and_emits_only_in_window_committed_rows() {
        let fs = CrashFs::new();
        let dir = Path::new("/read");
        fs.mkdir(dir).expect("directory");
        let scope = ScopeId(1);
        let quiet = ScopeId(2);
        let tablet = TabletId(1);
        let watermark = ReadWatermark::new(Epoch(1), TabletSeq(4));
        let slots = SlotRange::new(0, 127).expect("slots");
        let id = |local| SeriesId::encode(SlotId(0), local).expect("series ID");
        let mut directory = ReplicaSeriesDirectory::new(tablet, slots);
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
        let row = |local, timestamp_ms, value, seq| TimedSample {
            series_id: id(local),
            timestamp_ms,
            start_timestamp_ms: 0,
            value: SampleValue::Float(value),
            origin: OriginSeq::new(Epoch(1), TabletSeq(seq), 0),
        };
        let l0_path = dir.join("l0.part");
        let l1_path = dir.join("l1.part");
        write_l0_part_file(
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
        write_l1_part_file(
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

        let snapshot = SelectedReadView::<CrashFs> {
            scope,
            watermark,
            directory: Arc::new(directory),
            staging: StagingRows::from_iter([
                (scope, row(1, 5, 50.0, 3)),
                (scope, row(2, 30, 31.0, 5)),
            ]),
            l0: vec![fs.open(&l0_path, Open::READ).expect("pin L0")],
            l1: vec![fs.open(&l1_path, Open::READ).expect("pin L1")],
        };
        assert!(snapshot.has_label_aliases());
        fs.unlink(&l0_path).expect("retire L0 after pin");
        fs.unlink(&l1_path).expect("retire L1 after pin");

        let windows = [
            TimeRange {
                min_ts: 5,
                max_ts: 5,
            },
            TimeRange {
                min_ts: 30,
                max_ts: 30,
            },
        ];
        let mut observed = Vec::new();
        snapshot
            .visit_series(
                &windows,
                |def, selected| {
                    if def.canonical_labels[0].value == "selected" {
                        selected.extend_from_slice(&windows);
                    }
                },
                |error| error,
                |def, rows| {
                    observed.push((def.series_id, rows));
                    Ok(())
                },
            )
            .expect("read selected snapshot");
        assert_eq!(
            observed,
            [
                (id(1), vec![row(1, 5, 50.0, 3)]),
                (id(2), vec![row(2, 30, 30.0, 2)])
            ]
        );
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
        write_l1_part_file(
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
        write_l0_part_file(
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

        let make_view = || SelectedReadView::<CrashFs> {
            scope,
            watermark,
            directory: Arc::new(directory.clone()),
            staging: StagingRows::from_iter([
                (scope, row(1, 300, 3.9, 7)),  // LWW tie at 300 beats L0 seq 5
                (scope, row(1, 300, 9.9, 11)), // Above watermark — invisible!
            ]),
            l0: vec![fs.open(&l0_new, Open::READ).expect("open L0")],
            l1: vec![fs.open(&l1_old, Open::READ).expect("open L1")],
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
}

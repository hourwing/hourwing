// SPDX-License-Identifier: Apache-2.0
//! Committed definitions and optional per-series timestamp extrema for inspection.

use super::*;
use crate::codec::PageIndexEntry;
use hourwing_tablet_contract::CanonicalLabel;

pub struct InspectionRead<F: Fs> {
    view: SelectedReadView<F>,
    window: Option<TimeRange>,
}

fn covered(
    window: TimeRange,
    range: TimeRange,
    min: OriginSeq,
    max: OriginSeq,
    wm: ReadWatermark,
) -> bool {
    window.contains_range(range) && origin_bounds_fully_visible(min, max, wm)
}

impl<F: Fs, C: Clock> PersistentTabletPool<F, C> {
    /// A definition-only pin retains the directory without opening parts or pinning WAL rows.
    pub fn open_inspection_read(
        &self,
        tablet: TabletId,
        scope: ScopeId,
        watermark: ReadWatermark,
        window: Option<TimeRange>,
    ) -> Result<InspectionRead<F>> {
        let state = self
            .tablets
            .get(&tablet)
            .ok_or(ContractError::UnknownTablet(tablet))?;
        if !matches!(
            state.fence.role,
            TabletRole::Primary | TabletRole::Secondary
        ) {
            return Err(ContractError::InvalidArgument(
                "inspection requires a serving replica",
            ));
        }
        let view = self.pin_selected_parts(
            tablet,
            scope,
            watermark,
            window.as_slice(),
            |range, min, max, wm| window.is_some_and(|w| covered(w, range, min, max, wm)),
        )?;
        Ok(InspectionRead { view, window })
    }
}

fn indexed_bounds(
    include: &mut impl FnMut(SeriesId, TimeRange),
    bounds: impl Iterator<Item = SeriesTimeBounds>,
    pages: &[PageIndexEntry],
    fully_visible: bool,
    window: TimeRange,
    watermark: ReadWatermark,
    mut decode: impl FnMut(&PageIndexEntry) -> Result<Vec<TimedSample>>,
) -> Result<()> {
    // The validated page directory covers the sorted bounds in order. Only
    // the last ID can continue onto the next page (even across skipped pages).
    // Keep at most one page's partial IDs, never a part-wide set.
    let mut bounds = bounds.peekable();
    let mut partial = Vec::new();
    for page in pages {
        let continued = partial.last() == Some(&page.first_sid);
        partial.clear();
        if continued {
            partial.push(page.first_sid);
        }
        while let Some(bound) = bounds.next_if(|b| b.series_id <= page.last_sid) {
            if let Some(overlap) = window.intersect(bound.time_range) {
                if fully_visible && overlap == bound.time_range {
                    include(bound.series_id, overlap);
                } else {
                    partial.push(bound.series_id);
                }
            }
        }
        let same_epoch = page.min_origin.epoch == page.max_origin.epoch;
        if partial.is_empty()
            || !page.overlaps_time(window)
            || page.min_origin.epoch > watermark.epoch.0
            || (same_epoch && page.min_origin.tablet_seq > watermark.committed_seq.0)
        {
            continue;
        }
        let range = TimeRange {
            min_ts: page.min_ts,
            max_ts: page.max_ts,
        };
        if page.first_sid == page.last_sid
            && window.intersect(range) == Some(range)
            && (fully_visible
                || origin_bounds_fully_visible(page.min_origin, page.max_origin, watermark))
        {
            include(page.first_sid, range);
            continue;
        }
        for row in decode(page)? {
            let ts = row.timestamp_ms;
            if row.origin.is_visible_at(watermark)
                && (window.min_ts..=window.max_ts).contains(&ts)
                && partial.binary_search(&row.series_id).is_ok()
            {
                include(
                    row.series_id,
                    TimeRange {
                        min_ts: ts,
                        max_ts: ts,
                    },
                );
            }
        }
    }
    if bounds.next().is_some() {
        return Err(ContractError::CorruptFormat("uncovered inspection bounds"));
    }
    Ok(())
}

impl<F: Fs> InspectionRead<F> {
    /// Visit visible IDs in ascending order. The callback receives the label count,
    /// name + value bytes and a deferred decoder. It can reject before allocating
    /// any of this definition, or opening a time index. Errors stop the scan.
    pub fn try_visit_definitions<E>(
        &self,
        mut visit: impl FnMut(usize, usize, &dyn Fn() -> SeriesDef) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        let view = &self.view;
        let directory = &view.directory;
        for (series_id, first_origin) in
            directory.visible_series_ids_in_scope(view.scope, view.watermark)
        {
            let mut count = 0;
            let mut bytes = 0;
            directory.visit_labels(series_id, |name, value| {
                count += 1;
                bytes += name.len() + value.len();
                true
            });
            visit(count, bytes, &|| {
                // Both walks borrow the same immutable pin. In particular, a
                // pending definition also gets exactly the admitted capacity.
                let mut canonical_labels = Vec::with_capacity(count);
                directory.visit_labels(series_id, |name, value| {
                    canonical_labels.push(CanonicalLabel {
                        name: name.to_owned(),
                        value: value.to_owned(),
                    });
                    true
                });
                SeriesDef {
                    scope_id: view.scope,
                    series_id,
                    canonical_labels,
                    first_origin,
                }
            })?;
        }
        Ok(())
    }

    pub fn includes_time_bounds(&self) -> bool {
        self.window.is_some()
    }

    /// Stream committed, in-window extrema. Intersect these contributions with
    /// the visible definition IDs from this pin and count each ID only once.
    pub fn visit_time_bounds(self, mut include: impl FnMut(SeriesId, TimeRange)) -> Result<()> {
        let view = self.view;
        if let Some(window) = self.window {
            let l0 = view
                .l0_parts
                .values()
                .filter_map(|p| p.section_for_scope(view.scope))
                .filter(|s| {
                    covered(
                        window,
                        s.section_time_range,
                        s.min_origin,
                        s.max_origin,
                        view.watermark,
                    )
                })
                .map(|s| &s.series_time_bounds);
            let l1 = view
                .l1_parts
                .values()
                .filter(|p| {
                    p.scope_id == view.scope
                        && covered(
                            window,
                            p.time_window,
                            p.min_origin,
                            p.max_origin,
                            view.watermark,
                        )
                })
                .map(|p| &p.series_time_bounds);
            for bound in l0.chain(l1).flat_map(|bounds| bounds.iter()) {
                include(bound.series_id, bound.time_range);
            }
            let mut scratch = Vec::new();
            for (_, file) in view.l0 {
                let reader = L0PartReader::open(file)?;
                let section =
                    reader
                        .summary_for_scope(view.scope)
                        .ok_or(ContractError::CorruptFormat(
                            "missing inspection L0 section",
                        ))?;
                let index = reader
                    .read_section_index(view.scope)?
                    .ok_or(ContractError::CorruptFormat("missing inspection L0 index"))?;
                indexed_bounds(
                    &mut include,
                    index.series_time_bounds.iter().copied(),
                    &index.pages,
                    origin_bounds_fully_visible(
                        section.min_origin,
                        section.max_origin,
                        view.watermark,
                    ),
                    window,
                    view.watermark,
                    |page| reader.read_page(section, page, &mut scratch),
                )?;
            }
            for (_, file) in view.l1 {
                let reader = L1PartReader::open(file)?;
                let meta = reader.meta();
                indexed_bounds(
                    &mut include,
                    meta.series_time_bounds.iter(),
                    reader.pages(),
                    meta.is_fully_visible_at(view.watermark),
                    window,
                    view.watermark,
                    |page| reader.read_page(page, &mut scratch),
                )?;
            }
            for (scope, row) in view.staging.iter() {
                let ts = row.timestamp_ms;
                if *scope == view.scope
                    && row.origin.is_visible_at(view.watermark)
                    && (window.min_ts..=window.max_ts).contains(&ts)
                {
                    include(
                        row.series_id,
                        TimeRange {
                            min_ts: ts,
                            max_ts: ts,
                        },
                    );
                }
            }
        }
        Ok(())
    }

    pub fn read(self) -> Result<Vec<(SeriesDef, Option<TimeRange>)>> {
        let mut out = Vec::new();
        self.try_visit_definitions::<ContractError>(|_, _, decode| {
            out.push((decode(), None));
            Ok(())
        })?;
        self.visit_time_bounds(|id, range| {
            if let Ok(i) = out.binary_search_by_key(&id, |(def, _)| def.series_id) {
                let entry = out[i].1.get_or_insert(range);
                entry.min_ts = entry.min_ts.min(range.min_ts);
                entry.max_ts = entry.max_ts.max(range.max_ts);
            }
        })?;
        Ok(out)
    }
}

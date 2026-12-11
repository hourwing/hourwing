// SPDX-License-Identifier: Apache-2.0
//! Committed definitions and optional per-series timestamp extrema for inspection.

use super::*;
use crate::codec::PageIndexEntry;

pub struct InspectionRead<F: Fs> {
    view: SelectedReadView<F>,
    indexes: Option<TimeIndexes>,
}

struct TimeIndexes {
    window: TimeRange,
    l0: Arc<BTreeMap<u64, L0PartMeta>>,
    l1: Arc<BTreeMap<u64, SingleScopePartMeta>>,
}

// Origin summaries on existing disks are lexicographic. Across epochs they
// cannot certify the maximum component-wise tablet sequence.
fn covered(
    window: TimeRange,
    range: TimeRange,
    min: OriginSeq,
    max: OriginSeq,
    wm: ReadWatermark,
) -> bool {
    window.contains_range(range) && min.epoch == max.epoch && max.is_visible_at(wm)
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
        let indexes = window.map(|window| TimeIndexes {
            window,
            l0: state.l0_parts.clone(),
            l1: state.l1_parts.clone(),
        });
        Ok(InspectionRead { view, indexes })
    }
}

type Bounds = BTreeMap<SeriesId, TimeRange>;

fn include(out: &mut Bounds, id: SeriesId, range: TimeRange) {
    let entry = out.entry(id).or_insert(range);
    entry.min_ts = entry.min_ts.min(range.min_ts);
    entry.max_ts = entry.max_ts.max(range.max_ts);
}

fn indexed_bounds(
    out: &mut Bounds,
    bounds: &[SeriesTimeBounds],
    pages: &[PageIndexEntry],
    fully_visible: bool,
    window: TimeRange,
    watermark: ReadWatermark,
    mut decode: impl FnMut(&PageIndexEntry) -> Result<Vec<TimedSample>>,
) -> Result<()> {
    let mut partial = BTreeSet::new();
    for bound in bounds {
        if let Some(overlap) = window.intersect(bound.time_range) {
            if fully_visible && overlap == bound.time_range {
                include(out, bound.series_id, overlap);
            } else {
                partial.insert(bound.series_id);
            }
        }
    }
    if partial.is_empty() {
        return Ok(());
    }
    for page in pages {
        let same_epoch = page.min_origin.epoch == page.max_origin.epoch;
        if !page.overlaps_time(window)
            || page.min_origin.epoch > watermark.epoch.0
            || (same_epoch && page.min_origin.tablet_seq > watermark.committed_seq.0)
            || partial
                .range(page.first_sid..=page.last_sid)
                .next()
                .is_none()
        {
            continue;
        }
        let range = TimeRange {
            min_ts: page.min_ts,
            max_ts: page.max_ts,
        };
        if page.first_sid == page.last_sid
            && window.intersect(range) == Some(range)
            && (fully_visible || (same_epoch && page.is_fully_visible_at(watermark)))
        {
            include(out, page.first_sid, range);
            continue;
        }
        for row in decode(page)? {
            let ts = row.timestamp_ms;
            if row.origin.is_visible_at(watermark)
                && (window.min_ts..=window.max_ts).contains(&ts)
                && partial.contains(&row.series_id)
            {
                include(
                    out,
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

impl<F: Fs> InspectionRead<F> {
    pub fn read(self) -> Result<Vec<(SeriesDef, Option<TimeRange>)>> {
        let view = self.view;
        let defs = view
            .directory
            .visible_series_in_scope(view.scope, view.watermark);
        let mut out = Bounds::new();
        if let Some(indexes) = self.indexes {
            let window = indexes.window;
            let l0 = indexes
                .l0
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
            let l1 = indexes
                .l1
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
            for bound in l0.chain(l1).flatten() {
                include(&mut out, bound.series_id, bound.time_range);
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
                    &mut out,
                    &index.series_time_bounds,
                    &index.pages,
                    section.min_origin.epoch == section.max_origin.epoch
                        && section.is_fully_visible_at(view.watermark),
                    window,
                    view.watermark,
                    |page| reader.read_page(section, page, &mut scratch),
                )?;
            }
            for (_, file) in view.l1 {
                let reader = L1PartReader::open(file)?;
                let meta = reader.meta();
                indexed_bounds(
                    &mut out,
                    &meta.series_time_bounds,
                    reader.pages(),
                    meta.min_origin.epoch == meta.max_origin.epoch
                        && meta.is_fully_visible_at(view.watermark),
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
                        &mut out,
                        row.series_id,
                        TimeRange {
                            min_ts: ts,
                            max_ts: ts,
                        },
                    );
                }
            }
        }
        Ok(defs
            .into_iter()
            .map(|def| {
                let range = out.remove(&def.series_id);
                (def, range)
            })
            .collect())
    }
}

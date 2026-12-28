// SPDX-License-Identifier: Apache-2.0
//! Local, explicitly requested entity reads on an ordinary committed snapshot.

mod paged_metrics;
use super::SelectedReadView;
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityBitmap, EntityError, EntityHistory, EntityQuery, PodPlacement,
};
use hourwing_tablet_contract::{SeriesDef, SeriesId, TimeRange, TimedSample, SLOTS_PER_GROUP};
use std::mem::size_of;

impl<F: Fs> SelectedReadView<F> {
    fn entity_window(&self) -> Result<TimeRange, EntityError> {
        match self.windows.as_slice() {
            [window] => Ok(*window),
            _ => Err(EntityError::InvalidInput),
        }
    }

    /// Prepare one entity across metrics. An index depends only on this
    /// directory, scope, effective watermark and window. In particular it
    /// uses no per-part or staging hints that can change between pins.
    pub fn entity_bitmap<'a>(
        &self,
        history: &'a EntityHistory,
        entity: Entity<&'a str>,
        max_bytes: usize,
    ) -> Result<EntityBitmap<'a>, EntityError> {
        history.build_bitmap(
            &self.directory,
            self.scope,
            self.watermark,
            self.entity_window()?,
            entity,
            max_bytes,
        )
    }

    /// Each committed scan consumes one pin. Reuse the bitmap for another
    /// metric or label set on an equivalent pin. Reject stale pins, changed
    /// entities and insufficient working space before the first callback.
    pub fn visit_entity_bitmap<'a>(
        self,
        bitmap: &EntityBitmap<'a>,
        query: EntityQuery<'_>,
        visit: impl FnMut(PodPlacement<'a>, &SeriesDef, TimedSample) -> Result<(), EntityError>,
    ) -> Result<(), EntityError> {
        let window = self.entity_window()?;
        let ids = bitmap.select_ids(&self.directory, self.scope, self.watermark, window, query)?;
        self.visit_entity_ids(
            window,
            &ids,
            |id, out| {
                // One allocation for the whole scan, charged by read_bytes.
                out.reserve_exact(bitmap.max_windows());
                out.extend(bitmap.windows(id));
            },
            |id, ts| bitmap.placement_at(id, ts),
            visit,
        )
    }

    /// Pin one window (a singleton for a historical instant). Resolve
    /// entity postings before emitting any samples. Ordinary selected reads
    /// still own part pruning, committed visibility, and LWW deduplication.
    pub fn visit_entity_series<'a>(
        self,
        history: &'a EntityHistory,
        mut query: EntityQuery<'_>,
        visit: impl FnMut(PodPlacement<'a>, &SeriesDef, TimedSample) -> Result<(), EntityError>,
    ) -> Result<(), EntityError> {
        let window = self.entity_window()?;
        // Slot bounds are an optional accelerator. With a small allowance
        // keep just the interval and per-part time filters.
        let bounds =
            if query.max_bytes >= 2 * usize::from(SLOTS_PER_GROUP) * size_of::<(u16, u64, u64)>() {
                self.window_slot_bounds()
            } else {
                None
            };
        if let Some(index) = &bounds {
            query.max_bytes = query
                .max_bytes
                .checked_sub(index.heap_bytes())
                .ok_or(EntityError::Budget)?;
        }
        let selection = history.select(
            &self.directory,
            self.scope,
            self.watermark,
            bounds.as_ref(),
            window,
            query,
        )?;
        self.visit_entity_ids(
            window,
            selection.ids(),
            |id, out| out.extend(selection.windows(id)),
            |id, ts| selection.placement_at(id, ts),
            visit,
        )
    }

    fn visit_entity_ids<'a>(
        self,
        window: TimeRange,
        ids: &[SeriesId],
        windows: impl Fn(SeriesId, &mut Vec<TimeRange>),
        placement_at: impl Fn(SeriesId, i64) -> Option<PodPlacement<'a>>,
        mut visit: impl FnMut(PodPlacement<'a>, &SeriesDef, TimedSample) -> Result<(), EntityError>,
    ) -> Result<(), EntityError> {
        self.visit_series_selected(
            &[window],
            Some(ids),
            |def, out| {
                windows(def.series_id, out);
                false
            },
            EntityError::Storage,
            |def, rows| {
                for row in rows {
                    let path = placement_at(def.series_id, row.timestamp_ms)
                        .ok_or(EntityError::AmbiguousHistory)?;
                    visit(path, def, row)?;
                }
                Ok(())
            },
        )
    }
}

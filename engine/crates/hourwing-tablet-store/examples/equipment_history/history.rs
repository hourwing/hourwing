// SPDX-License-Identifier: Apache-2.0
//! One local primary, one confirmed cell and one committed temperature series.
//! The inventory and inspection ledger are caller-supplied valid-time evidence.

// Also included by path from the maintenance example and both integration tests.
#[path = "history/tiered.rs"]
#[allow(dead_code)] // Explicit opt-in. The local examples need no archive.
pub mod tiered;

use hourwing_faultfs::RealFs;
pub use hourwing_tablet_contract::equipment_history::{
    interval, Asset, Fact, Interval, Record, Resolution, Status,
};
use hourwing_tablet_contract::equipment_history::{HistoryError, Timeline, MAX_RECORDS};
use hourwing_tablet_contract::{
    ContractError, LabelTerm, ReadWatermark, SeriesDef, SeriesId, SimClock, TabletId, TimeRange,
    TimedSample, ValueSelector,
};
use hourwing_tablet_store::PersistentTabletPool;

pub type Pool = PersistentTabletPool<RealFs, SimClock>;
pub const TABLET: TabletId = TabletId(1);

/// The caller confirms the cell exists and owns this series for the entire grant.
/// History records cannot extend this interval or choose the tenant or series.
#[derive(Clone, Copy, Debug)]
pub struct Binding<'a> {
    pub cell: Asset<'a>,
    pub series_id: SeriesId,
    pub valid: Interval,
}

/// Keep coverage even for intervals with no temperature observations.
#[derive(Debug, PartialEq)]
pub struct Segment<'a> {
    pub valid: Interval,
    pub pack: Resolution<Asset<'a>>,
    pub inspection: Resolution<Status>,
    pub samples: Vec<TimedSample>,
}

#[derive(Clone, Copy, Debug)]
pub struct Budget {
    pub records: usize,
    pub candidates: usize,
    pub samples: usize,
}

pub const LIMITS: Budget = Budget {
    records: MAX_RECORDS,
    candidates: 16,
    samples: 64,
};
const MAX_INDEXED_SERIES: u64 = 128;

#[derive(Debug, PartialEq, Eq)]
pub enum ReadError {
    Identity,
    Interval,
    Series,
    IndexRequired,
    Budget,
    Storage(ContractError),
}

impl From<ContractError> for ReadError {
    fn from(error: ContractError) -> Self {
        Self::Storage(error)
    }
}

impl From<HistoryError> for ReadError {
    fn from(error: HistoryError) -> Self {
        match error {
            HistoryError::Identity => Self::Identity,
            HistoryError::Interval => Self::Interval,
            HistoryError::Budget => Self::Budget,
        }
    }
}

struct Resolved<'a> {
    timeline: Timeline<'a>,
    range: TimeRange,
    id: SeriesId,
    max_samples: usize,
    segments: Vec<Segment<'a>>,
}

impl<'a> Resolved<'a> {
    fn new(
        binding: Binding<'a>,
        window: Interval,
        history: &[Record<'a>],
        budget: Budget,
    ) -> Result<Self, ReadError> {
        if history.len() > budget.records {
            return Err(ReadError::Budget);
        }
        let timeline = Timeline::resolve(binding.cell, binding.valid, window, history)?;
        let segments = timeline
            .periods()
            .iter()
            .map(|period| Segment {
                valid: period.valid,
                pack: period.pack,
                inspection: period.inspection,
                samples: Vec::new(),
            })
            .collect();
        Ok(Self {
            timeline,
            range: TimeRange::half_open(window.from_ms, window.until_ms)?,
            id: binding.series_id,
            max_samples: budget.samples.min(LIMITS.samples),
            segments,
        })
    }

    // Both readers deliver at most one complete, already merged series.
    fn attach(&mut self, rows: Vec<TimedSample>) -> Result<(), ReadError> {
        if rows.len() > self.max_samples {
            return Err(ReadError::Budget);
        }
        for row in rows {
            if row.timestamp_ms < self.range.min_ts {
                return Err(ReadError::Series);
            }
            let (index, _) = self
                .timeline
                .at(row.timestamp_ms)
                .ok_or(ReadError::Interval)?;
            let segment = self.segments.get_mut(index).ok_or(ReadError::Interval)?;
            if row.series_id != self.id {
                return Err(ReadError::Series);
            }
            segment.samples.push(row);
        }
        Ok(())
    }
}

fn committed_series(
    pool: &Pool,
    binding: Binding<'_>,
    budget: Budget,
) -> Result<(ReadWatermark, SeriesDef), ReadError> {
    let scope = binding.cell.scope;
    let labels = binding.cell.temperature_labels()?;
    let fence = pool.tablet_fence_state(TABLET)?;
    let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
    let (_, directory) = pool.primary_allocator_and_directory(TABLET)?;
    // Only the eager, small local index is supported. A cache miss on a
    // demoted index could otherwise fall back to scanning definitions.
    if pool.config().label_cache_bytes.is_some() {
        return Err(ReadError::IndexRequired);
    }
    if directory.label_index_stats().series > MAX_INDEXED_SERIES {
        return Err(ReadError::Budget);
    }
    let terms = labels
        .iter()
        .map(|label| LabelTerm::Require {
            name: label.name.as_bytes(),
            values: ValueSelector::Exact(label.value.as_bytes()),
        })
        .collect();
    // The same lookup as SelectedReadView::label_candidates, without pinning
    // any parts before the tiered reader has admitted its storage budgets.
    let ids = directory
        .label_candidates(scope, &[terms])
        .ok_or(ReadError::IndexRequired)?;
    if ids.len() > budget.candidates.min(LIMITS.candidates) {
        return Err(ReadError::Budget);
    }
    // A posting is a superset. Check the complete definition even when the
    // requested window contains no rows. Never choose the first matching ID.
    let id = binding.series_id;
    if ids.binary_search(&id).is_err() {
        return Err(ReadError::Series);
    }
    let definition = directory.get(id).ok_or(ReadError::Series)?;
    if definition.scope_id != scope
        || definition.canonical_labels != labels
        || !definition.first_origin.is_visible_at(watermark)
    {
        return Err(ReadError::Series);
    }
    Ok((watermark, definition))
}

pub fn read<'a>(
    pool: &Pool,
    binding: Binding<'a>,
    window: Interval,
    history: &[Record<'a>],
    budget: Budget,
) -> Result<Vec<Segment<'a>>, ReadError> {
    let mut resolved = Resolved::new(binding, window, history, budget)?;
    let (watermark, definition) = committed_series(pool, binding, budget)?;
    let range = resolved.range;
    let view = pool.open_selected_read_view(TABLET, binding.cell.scope, watermark, &[range])?;

    // One selected read preserves the store's committed visibility, LWW and
    // original sample identity. The store materializes one series per callback.
    view.visit_series_selected(
        &[range],
        Some(&[binding.series_id]),
        |def, out| {
            if def == &definition {
                out.push(range);
            }
            false
        },
        ReadError::Storage,
        |_, rows| resolved.attach(rows),
    )?;
    Ok(resolved.segments)
}

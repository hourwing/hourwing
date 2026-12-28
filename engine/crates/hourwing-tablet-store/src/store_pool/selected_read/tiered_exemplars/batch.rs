// SPDX-License-Identifier: Apache-2.0
//! Explicit three-tier reads for independently authorized IDs at one cut.

use super::{
    row_buffer, staging, visible_def, Cell, Clock, ColdIndexError, ColdQueryBudget,
    ColdWindowAccess, ColdWindowIndex, ColdWindowSource, ContractError, FirstGuard, L1Window,
    PartObjects, ReadWatermark, RealFs, Result, SeriesId, SharedPoolLock, Snapshot, TimeRange,
    TimedExemplar,
};
use crate::store_pool::cold_index::window::batch::{
    ColdBatchLimits, ColdBatchWindow, MAX_BATCH_SERIES,
};
use std::collections::BTreeMap;

#[derive(Debug, PartialEq)]
pub struct BatchExemplarSeries {
    pub series_id: SeriesId,
    pub exemplars: Vec<TimedExemplar>,
    /// Matching hot rows before cross-tier deduplication.
    pub staging_rows: usize,
    pub l0_rows: usize,
}

#[derive(Debug, PartialEq)]
pub struct TieredBatchExemplars {
    pub watermark: ReadWatermark,
    /// Request order, including IDs without visible points.
    pub series: Vec<BatchExemplarSeries>,
    pub l0_parts: usize,
    /// L1 references before the cold planner merges equal part IDs.
    pub l1_candidates: usize,
    /// One set of counters for the entire L1 union.
    pub l1: ColdWindowAccess,
}

// query_batch validates the original grants again. Check them here before
// even looking up an ID in the live directory or opening a hot part.
pub(in crate::store_pool::selected_read) fn authorize(
    grants: &BTreeMap<SeriesId, L1Window>,
    ids: &[SeriesId],
    request: L1Window,
    max_series: usize,
) -> Result<()> {
    if ids.is_empty() || ids.len() > max_series.min(MAX_BATCH_SERIES) {
        return Err(ContractError::InvalidArgument("tiered exemplar series limit").into());
    }
    TimeRange::inclusive(request.range.min_ts, request.range.max_ts)?;
    for (i, id) in ids.iter().enumerate() {
        if ids[..i].contains(id)
            || !grants.get(id).is_some_and(|grant| {
                grant.tablet_id == request.tablet_id
                    && grant.scope_id == request.scope_id
                    && grant.watermark == request.watermark
                    && grant.range.contains_range(request.range)
            })
        {
            return Err(ContractError::InvalidArgument("invalid tiered exemplar grant").into());
        }
    }
    Ok(())
}

impl ColdWindowIndex {
    /// Read one complete window for up to 16 distinct IDs. Supply independent
    /// policy grants for this index, an empty projection separate from the
    /// serving pool and a zero-capacity tier with cache statistics enabled.
    /// A stale snapshot or any failed binding, read or limit aborts the batch.
    ///
    /// The catalog passes, staging vector, overlapping L0 sections and output
    /// reservation are shared. As for the single-ID read, reserve worst-case
    /// L0 labels and output/sort slots before decoding. Each L1 selection
    /// spends the remaining shared probe and candidate budgets. The reader
    /// charges whole unique parts, including unrelated rows, and meters live
    /// payload and sample-series quota during decoding.
    pub fn query_tiered_exemplars_batch<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        mut limits: ColdBatchLimits,
    ) -> Result<TieredBatchExemplars> {
        authorize(grants, series, request, limits.max_series)?;
        let (snapshot, manifest) = {
            let guard = pool.lock_exclusive();
            let snapshot = Snapshot::capture::<C>(
                &guard,
                series,
                request,
                &mut limits.query,
                &mut limits.window,
            )?;
            (snapshot, guard.manifest_seq())
        };
        if source.local_root == snapshot.root.as_path() {
            return Err(ContractError::InvalidArgument("expected separate projection").into());
        }
        let (hot, l0_end) =
            snapshot.read_hot(series, request, limits.window.max_part_bytes, None)?;

        // The empty-window check compares catalog handles without another
        // scan. Transfer this very guard to the one cold planning pass.
        let guard = pool.lock_exclusive();
        if guard.manifest_seq() != manifest {
            return Err(ColdIndexError::StaleIndex.into());
        }
        snapshot.revalidate_catalogs::<C>(&guard, series, request)?;
        let mut cold = self.query_batch::<C, S>(
            &FirstGuard::<C, _> {
                pool,
                first: Cell::new(Some(guard)),
            },
            grants,
            series,
            request,
            source,
            limits,
        )?;
        let counts = snapshot.merge_batch(series, hot, l0_end, &mut cold)?;
        let result = TieredBatchExemplars {
            watermark: snapshot.view.watermark,
            series: cold
                .series
                .into_iter()
                .zip(counts)
                .map(|(item, count)| BatchExemplarSeries {
                    series_id: item.series_id,
                    exemplars: item.exemplars,
                    staging_rows: count.staging_rows,
                    l0_rows: count.l0_rows,
                })
                .collect(),
            l0_parts: snapshot.l0_ids.len(),
            l1_candidates: cold.candidates,
            l1: cold.access,
        };
        let guard = pool.lock_exclusive();
        if guard.manifest_seq() != manifest {
            return Err(ColdIndexError::StaleIndex.into());
        }
        snapshot.revalidate::<C>(&guard, series, request)?;
        Ok(result)
    }
}

#[derive(Clone, Copy, Default)]
pub(in crate::store_pool::selected_read) struct HotCounts {
    staging_rows: usize,
    l0_rows: usize,
}

fn destination(ids: &[SeriesId], id: SeriesId) -> Result<usize> {
    ids.iter()
        .position(|&candidate| candidate == id)
        .ok_or_else(|| ColdIndexError::StaleIndex.into())
}

impl Snapshot {
    pub(in crate::store_pool::selected_read) fn l0_part_count(&self) -> usize {
        self.l0_ids.len()
    }

    pub(in crate::store_pool::selected_read) fn read_hot(
        &self,
        series: &[SeriesId],
        request: L1Window,
        max_part_bytes: usize,
        combined_budget: Option<&mut ColdQueryBudget>,
    ) -> Result<(Vec<TimedExemplar>, usize)> {
        // Paged definitions and actual L0 file sizes require unlocked I/O.
        // Reject a bad hot source before spending any archive GETs.
        for &id in series {
            if visible_def(
                &self.view.directory,
                request.scope_id,
                request.watermark,
                id,
            )
            .is_none_or(|def| def.series_id != id)
            {
                return Err(ColdIndexError::StaleIndex.into());
            }
        }
        let index_blocks = if let Some(budget) = combined_budget {
            budget.max_examined_parts = budget
                .max_examined_parts
                .checked_sub(self.l0_ids.len())
                .ok_or(ColdIndexError::QueryBudget)?;
            Some(&mut budget.max_index_blocks)
        } else {
            None
        };
        let mut hot = row_buffer(self.hot_capacity)?;
        self.read_l0(series, request, max_part_bytes, index_blocks, &mut hot)?;
        let l0_end = hot.len();
        for (row, visible) in staging(&self.view, series) {
            if visible {
                hot.push(row.clone());
            }
        }
        Ok((hot, l0_end))
    }

    // Merge only the exemplar column. The same ColdBatchSeries may also
    // hold sample winners for the joint read. Neither column keys the other.
    pub(in crate::store_pool::selected_read) fn merge_batch(
        &self,
        ids: &[SeriesId],
        hot: Vec<TimedExemplar>,
        l0_end: usize,
        cold: &mut ColdBatchWindow,
    ) -> Result<[HotCounts; MAX_BATCH_SERIES]> {
        if ids.len() > MAX_BATCH_SERIES
            || cold.series.len() != ids.len()
            || cold.access.touched_parts < self.cold_exemplar_parts
            || hot.len() > self.hot_capacity
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        let mut counts = [HotCounts::default(); MAX_BATCH_SERIES];
        for (i, row) in hot.iter().enumerate() {
            let dst = &mut counts[destination(ids, row.series_id)?];
            if i < l0_end {
                dst.l0_rows += 1;
            } else {
                dst.staging_rows += 1;
            }
        }

        // Size each output from its actual share of the union. The temporary
        // hot vector uses the second set of slots until the stable sorts.
        let mut remaining = self.cold_capacity;
        for (i, src) in cold.series.iter_mut().enumerate() {
            if ids[i] != src.series_id {
                return Err(ColdIndexError::StaleIndex.into());
            }
            remaining = remaining
                .checked_sub(src.exemplars.len())
                .ok_or(ColdIndexError::StaleIndex)?;
            let capacity = src
                .exemplars
                .len()
                .checked_add(counts[i].l0_rows)
                .and_then(|n| n.checked_add(counts[i].staging_rows))
                .ok_or(ColdIndexError::QueryBudget)?;
            let archived = std::mem::replace(&mut src.exemplars, row_buffer(capacity)?);
            src.exemplars.extend(archived);
        }
        // Keep the first origin in L1 part order, L0 catalog order, then
        // staging append order, exactly as the ordinary committed view does.
        for row in hot {
            cold.series[destination(ids, row.series_id)?]
                .exemplars
                .push(row);
        }
        for dst in &mut cold.series {
            dst.exemplars.sort_by(TimedExemplar::cmp_order);
            dst.exemplars.dedup_by(|a, b| a.same_point(b));
        }
        Ok(counts)
    }
}

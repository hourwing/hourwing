// SPDX-License-Identifier: Apache-2.0
//! One exact committed view, two independently authorized columns.

use super::{
    authorize, spend, ArchiveCheck, BatchPin, Cell, Clock, ColdBatchLimits, ColdBatchSeries,
    ColdIndexError, ColdWindowAccess, ColdWindowIndex, ColdWindowSource, ContractError, L1Window,
    PartObjects, PlanningLock, ReadWatermark, RealFs, Result, SeriesId, SharedPoolLock,
};
use crate::store_pool::selected_read::tiered_exemplars::{batch as exemplars, Snapshot};
use std::collections::BTreeMap;

#[derive(Debug, PartialEq)]
pub struct TieredCombinedBatch {
    pub watermark: ReadWatermark,
    /// Request order, including IDs with one or both columns empty. Points
    /// within an ID are independent, even when they share a timestamp.
    pub series: Vec<ColdBatchSeries>,
    /// Matching hot rows before each column's own deduplication.
    pub staging_samples: usize,
    pub l0_samples: usize,
    pub l0_sample_parts: usize,
    pub l0_sample_pages: usize,
    pub staging_exemplars: usize,
    pub l0_exemplars: usize,
    pub l0_exemplar_parts: usize,
    /// References before deduplication and access counters for the L1 union.
    pub candidates: usize,
    pub l1: ColdWindowAccess,
}

impl ColdWindowIndex {
    /// Explicit three-tier read for up to 16 distinct IDs. Supply two
    /// independent trusted policy maps. Each sample grant must match the
    /// exact window and each exemplar grant must cover it on the same
    /// route and cut. Any missing authorization rejects the entire request.
    /// Use an empty, separate projection, verified receipts and an exclusive
    /// stats-enabled archive tier with zero cache capacity.
    ///
    /// One budget covers both pins, hot reads, merges and the archive union.
    /// A mixed L0 file pays for both opens, index checks and references.
    /// Charge all staging exemplars, the committed sample prefix, both
    /// overlapping L0 streams and all rows in unique L1 parts before filtering.
    /// Reserve hot labels, histograms, merge and sort slots plus the cold
    /// reader's payload. The cold series list doubles as the output. Shared
    /// pins, allocator overhead and decoder scratch are separate. Tight
    /// budgets can fail conservatively, including uncertain sample quota
    /// overlaps and insufficient probes for the full pinned L1 sample set.
    #[allow(clippy::too_many_arguments)]
    pub fn query_tiered_batch_combined<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        sample_grants: &BTreeMap<SeriesId, L1Window>,
        exemplar_grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        mut limits: ColdBatchLimits,
    ) -> Result<TieredCombinedBatch> {
        if std::ptr::eq(sample_grants, exemplar_grants) {
            return Err(ContractError::InvalidArgument("expected independent tier grants").into());
        }
        // For every requested ID the intersection is exactly the sample
        // grant. Neither a wider exemplar grant nor extra IDs widen the read.
        authorize(sample_grants, series, request, limits.max_series)?;
        exemplars::authorize(exemplar_grants, series, request, limits.max_series)?;

        let (pin, points) = {
            let guard = pool.lock_exclusive();
            let pin = BatchPin::capture::<C>(&guard, series, request, &mut limits)?;
            if series.iter().any(|id| !pin.slots.contains(id.slot())) {
                return Err(ColdIndexError::StaleIndex.into());
            }
            let points = Snapshot::capture::<C>(
                &guard,
                series,
                request,
                &mut limits.query,
                &mut limits.window,
            )?;
            (pin, points)
        };
        let archive = ArchiveCheck::start(&source, &pin.samples.root)?;
        let (hot_points, l0_exemplars) = points.read_hot(
            series,
            request,
            limits.window.max_part_bytes,
            Some(&mut limits.query),
        )?;
        let staging_exemplars = hot_points.len() - l0_exemplars;
        let hot = pin.read_hot(series, request, &mut limits)?;
        let l0_samples = hot.rows.len() - hot.staging_rows;
        pin.require_cold_probes(series.len(), &mut limits)?;

        let guard = pool.lock_exclusive();
        pin.revalidate::<C>(&guard, request)?;
        points.revalidate_catalogs::<C>(&guard, series, request)?;
        let mut cold = self.query_batch::<C, S>(
            &PlanningLock::<C, _> {
                pool,
                first: Cell::new(Some(guard)),
            },
            sample_grants,
            series,
            request,
            source,
            limits,
        )?;
        hot.reserved.merge(series, &mut cold, hot.rows)?;
        points.merge_batch(series, hot_points, l0_exemplars, &mut cold)?;
        archive.verify(cold.access)?;

        let guard = pool.lock_exclusive();
        pin.revalidate::<C>(&guard, request)?;
        points.revalidate::<C>(&guard, series, request)?;
        Ok(TieredCombinedBatch {
            watermark: request.watermark,
            series: cold.series,
            staging_samples: hot.staging_rows,
            l0_samples,
            l0_sample_parts: pin.samples.view.l0.len(),
            l0_sample_pages: hot.l0_pages,
            staging_exemplars,
            l0_exemplars,
            l0_exemplar_parts: points.l0_part_count(),
            candidates: cold.candidates,
            l1: cold.access,
        })
    }
}

impl BatchPin {
    // With too few probes the cold planner may retain a sample-only part
    // on header evidence alone. Don't let the extra hot work cause more
    // GETs. Check a conservative upper bound without opening any index or
    // selecting parts. query_batch debits the actual probes exactly once.
    fn require_cold_probes(&self, count: usize, limits: &mut ColdBatchLimits) -> Result<()> {
        let view = &self.samples.view;
        spend(&mut limits.query.max_examined_parts, view.l1.len())?;
        let mut available = limits.query.max_index_blocks;
        for (id, _) in &view.l1 {
            let part = view.l1_parts.get(id).ok_or(ColdIndexError::StaleIndex)?;
            let bounds = &part.series_time_bounds;
            let probes = bounds
                .block_count()
                .checked_add(usize::from(!part.series_bitmap.shares_index(bounds)))
                .and_then(|n| n.checked_mul(count))
                .ok_or(ColdIndexError::QueryBudget)?;
            spend(&mut available, probes)?;
        }
        Ok(())
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Opt-in, exact-ID batch reads. Pin staging and both catalogs once, then
//! transfer the rechecked lock directly to the archive batch planner.

mod combined;

use super::{
    charge, charge_merge, upsert_lww, Clock, ColdIndexError, ColdWindowAccess, ColdWindowError,
    ColdWindowSource, ContractError, L1Window, PartObjects, PersistentTabletPool, ReadWatermark,
    RealFs, Result, SamplePin, SeriesId, SharedPoolLock, TabletSeq, TimedSample, WindowQueryError,
};
use crate::l1_part::cold::{ColdCacheStats, ColdTier};
use crate::store_pool::cold_index::window::{
    batch::{ColdBatchLimits, ColdBatchSeries, ColdBatchWindow, MAX_BATCH_SERIES},
    ColdWindowIndex, WindowRead,
};
use crate::TabletFenceSnapshot;
use hourwing_tablet_contract::{ScopeGroupId, SlotRange, TimeRange};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::mem::size_of;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

#[derive(Debug, PartialEq)]
pub struct TieredBatchSeries {
    pub series_id: SeriesId,
    pub samples: Vec<TimedSample>,
}

#[derive(Debug, PartialEq)]
pub struct TieredBatchSamples {
    pub watermark: ReadWatermark,
    /// In request order, including authorized misses. No exemplars.
    pub series: Vec<TieredBatchSeries>,
    /// Visible hot rows before LWW.
    pub staging_rows: usize,
    pub l0_rows: usize,
    pub l0_parts: usize,
    pub l0_pages: usize,
    /// L1 references before deduplication. Reader counters cover the union.
    pub candidates: usize,
    pub l1: ColdWindowAccess,
}

impl ColdWindowIndex {
    /// Read one exact window for up to 16 distinct IDs. Supply independent
    /// policy grants, each for this route, cut and inclusive interval, plus a
    /// separate empty projection, verified receipts and an exclusive,
    /// stats-enabled zero-capacity tier. A changed publication requires retry.
    ///
    /// In addition to query_batch, charge the selected pin's catalog pass,
    /// pinned references, hot metadata visits and index probes to query.
    /// max_parts and max_selected_rows bound pool-wide parts and staging
    /// before pinning. Charge the pinned staging prefix and overlapping L0
    /// sections once, then pass the remaining rows to the unique L1 read.
    /// Payload includes both result lists, hot rows and histograms, merge and
    /// output slots, and the cold reader's pre-projection payload. Shared
    /// pins, allocator overhead and one decoder's workspace are separate.
    /// A hot series reserves a slot unless an L1 hit can be proved. Tight
    /// quotas may therefore reject uncertain overlaps conservatively.
    /// This path includes exemplar candidates in its archive read. See
    /// [`Self::query_tiered_batch_samples_only`] to omit that supplement.
    pub fn query_tiered_batch_samples<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        limits: ColdBatchLimits,
    ) -> Result<TieredBatchSamples> {
        self.with_exemplars()
            .read_tiered_samples::<C, S>(pool, grants, series, request, source, limits)
    }

    /// Like [`Self::query_tiered_batch_samples`], with the same exact grants,
    /// committed view and budgets, but read only the union of live L1 sample
    /// candidates. Keep uncertain candidates when probes are unavailable.
    /// Each selected part still requires a verified receipt and a full read,
    /// including the cost of any exemplars it contains. Return samples only.
    pub fn query_tiered_batch_samples_only<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        limits: ColdBatchLimits,
    ) -> Result<TieredBatchSamples> {
        self.samples_only()
            .read_tiered_samples::<C, S>(pool, grants, series, request, source, limits)
    }
}

impl WindowRead<'_> {
    fn read_tiered_samples<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        grants: &BTreeMap<SeriesId, L1Window>,
        series: &[SeriesId],
        request: L1Window,
        source: ColdWindowSource<'_, S>,
        mut limits: ColdBatchLimits,
    ) -> Result<TieredBatchSamples> {
        authorize(grants, series, request, limits.max_series)?;
        let pin = {
            let guard = pool.lock_exclusive();
            BatchPin::capture::<C>(&guard, series, request, &mut limits)?
        };
        let archive = ArchiveCheck::start(&source, &pin.samples.root)?;
        charge::<TieredBatchSeries>(&mut limits.window, series.len())?;
        let hot = pin.read_hot(series, request, &mut limits)?;
        let l0_rows = hot.rows.len() - hot.staging_rows;

        let guard = pool.lock_exclusive();
        pin.revalidate::<C>(&guard, request)?;
        let mut cold = self.query_batch::<C, S>(
            &PlanningLock::<C, _> {
                pool,
                first: Cell::new(Some(guard)),
            },
            grants,
            series,
            request,
            source,
            limits,
        )?;
        let access = cold.access;
        archive.verify(access)?;
        hot.reserved.merge(series, &mut cold, hot.rows)?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(series.len())
            .map_err(|_| ColdIndexError::QueryBudget)?;
        output.extend(cold.series.into_iter().map(|item| TieredBatchSeries {
            series_id: item.series_id,
            samples: item.samples,
        }));
        pin.revalidate::<C>(&pool.lock_exclusive(), request)?;
        Ok(TieredBatchSamples {
            watermark: request.watermark,
            series: output,
            staging_rows: hot.staging_rows,
            l0_rows,
            l0_parts: pin.samples.view.l0.len(),
            l0_pages: hot.l0_pages,
            candidates: cold.candidates,
            l1: access,
        })
    }
}

struct ArchiveCheck<'a, S> {
    projection: &'a Path,
    directory: (u64, u64),
    tier: &'a ColdTier<S>,
    before: ColdCacheStats,
}

impl<'a, S: PartObjects> ArchiveCheck<'a, S> {
    fn stats(tier: &ColdTier<S>) -> Result<ColdCacheStats> {
        tier.cache_stats()
            .filter(|s| s.budget_bytes == 0)
            .ok_or_else(|| {
                ContractError::InvalidArgument(
                    "tiered batch requires stats and zero cache capacity",
                )
                .into()
            })
    }

    fn start(source: &ColdWindowSource<'a, S>, root: &Path) -> Result<Self> {
        let directory = empty_projection(source.local_root)?;
        if directory == identity(root)? {
            return Err(ContractError::InvalidArgument("shared tiered batch root").into());
        }
        Ok(Self {
            projection: source.local_root,
            directory,
            tier: source.tier,
            before: Self::stats(source.tier)?,
        })
    }

    fn verify(self, access: ColdWindowAccess) -> Result<()> {
        let after = Self::stats(self.tier)?;
        if access.archive_bindings != access.archived_parts
            || access.touched_parts != access.archived_parts
            || access.local_parts != 0
            || after.object_gets.checked_sub(self.before.object_gets)
                != Some(access.archived_parts as u64)
            || after.fetched_bytes.checked_sub(self.before.fetched_bytes)
                != Some(access.backfill_bytes as u64)
            || empty_projection(self.projection)? != self.directory
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        Ok(())
    }
}

fn authorize(
    grants: &BTreeMap<SeriesId, L1Window>,
    series: &[SeriesId],
    request: L1Window,
    max_series: usize,
) -> Result<()> {
    TimeRange::inclusive(request.range.min_ts, request.range.max_ts)?;
    if series.is_empty() || series.len() > max_series.min(MAX_BATCH_SERIES) {
        return Err(ContractError::InvalidArgument("tiered batch series count").into());
    }
    for (i, id) in series.iter().enumerate() {
        if series[..i].contains(id)
            || !grants.get(id).is_some_and(|grant| {
                grant.tablet_id == request.tablet_id
                    && grant.scope_id == request.scope_id
                    && grant.watermark == request.watermark
                    && grant.range == request.range
            })
        {
            return Err(ContractError::InvalidArgument("invalid tiered batch grant").into());
        }
    }
    Ok(())
}

fn identity(path: &Path) -> Result<(u64, u64)> {
    let meta = fs::metadata(path)
        .map_err(|e| ContractError::StorageIo(format!("stat tiered batch directory: {e}")))?;
    Ok((meta.dev(), meta.ino()))
}

fn empty_projection(path: &Path) -> Result<(u64, u64)> {
    let mut entries = fs::read_dir(path)
        .map_err(|e| ContractError::StorageIo(format!("read tiered batch projection: {e}")))?;
    if entries.next().is_some() {
        return Err(ContractError::InvalidArgument("nonempty tiered batch projection").into());
    }
    identity(path)
}

// query_batch drops its planning guard before binding or GET. Never validate
// one guard and let the planner reacquire a potentially different pool.
struct PlanningLock<'a, C: Clock, L: SharedPoolLock<RealFs, C>> {
    pool: &'a L,
    first: Cell<Option<L::Guard<'a>>>,
}

impl<'a, C: Clock, L: SharedPoolLock<RealFs, C>> SharedPoolLock<RealFs, C>
    for PlanningLock<'a, C, L>
{
    type Guard<'g>
        = L::Guard<'a>
    where
        Self: 'g;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.first
            .take()
            .unwrap_or_else(|| self.pool.lock_exclusive())
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.first.take().or_else(|| self.pool.try_lock_exclusive())
    }
}

struct BatchPin {
    samples: SamplePin,
    pool: Arc<TabletFenceSnapshot>,
    manifest: u64,
    checkpoint: TabletSeq,
    group: ScopeGroupId,
    slots: SlotRange,
}

struct HotSamples {
    rows: Vec<TimedSample>,
    l0_pages: usize,
    staging_rows: usize,
    reserved: Reservation,
}

fn spend(left: &mut usize, n: usize) -> Result<()> {
    *left = left.checked_sub(n).ok_or(ColdIndexError::QueryBudget)?;
    Ok(())
}

impl BatchPin {
    fn capture<C: Clock>(
        pool: &PersistentTabletPool<RealFs, C>,
        series: &[SeriesId],
        request: L1Window,
        limits: &mut ColdBatchLimits,
    ) -> Result<Self> {
        let tablet = request.tablet_id;
        let fence = pool.tablet_fence_state(tablet)?;
        let coverage = pool.tablet_coverage(tablet)?;
        let cut = request.watermark;
        if fence.tablet_id != tablet
            || coverage.tablet_id != tablet
            || coverage.slot_range != fence.slot_range
            || fence.checkpoint_cut_seq > fence.durable_seq
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        if cut.committed_seq > fence.committed_seq {
            return Err(
                ColdIndexError::Storage(ContractError::ReadWatermarkNotReached {
                    tablet_id: tablet,
                    committed_seq: fence.committed_seq,
                    required_seq: cut.committed_seq,
                })
                .into(),
            );
        }
        // Empty windows only clone handles. Bound the catalog walk before
        // pinning files, including parts belonging to other scopes.
        let catalogs = pool.open_selected_read_view(tablet, request.scope_id, cut, &[])?;
        for &id in series {
            if !catalogs
                .directory
                .known_series_origin(request.scope_id, id)
                .is_ok_and(|origin| origin.is_visible_at(cut))
            {
                return Err(ColdIndexError::Storage(ContractError::UnknownSeriesId {
                    tablet_id: tablet,
                    scope_id: request.scope_id,
                    series_id: id,
                })
                .into());
            }
        }

        let query = &mut limits.query;
        spend(&mut query.max_examined_parts, catalogs.l0_parts.len())?;
        spend(&mut query.max_examined_parts, catalogs.l1_parts.len())?;
        let samples = SamplePin::open(pool, request, &limits.window)?;
        let view = &samples.view;
        spend(&mut query.max_candidates, view.l0.len())?;
        spend(&mut query.max_candidates, view.l1.len())?;
        // Section admission, L0 decoding, and the L1 bounds pass below.
        let l0_visits = view
            .l0
            .len()
            .checked_mul(2)
            .ok_or(ColdIndexError::QueryBudget)?;
        spend(&mut query.max_examined_parts, l0_visits)?;
        spend(&mut query.max_examined_parts, view.l1.len())?;
        Ok(Self {
            samples,
            pool: pool.fence_snapshot(),
            manifest: pool.manifest_seq(),
            checkpoint: fence.checkpoint_cut_seq,
            group: coverage.scope_group,
            slots: fence.slot_range,
        })
    }

    fn revalidate<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        request: L1Window,
    ) -> Result<()> {
        self.samples.revalidate(pool, request)?;
        let fence = pool.tablet_fence_state(request.tablet_id)?;
        let coverage = pool.tablet_coverage(request.tablet_id)?;
        if !Arc::ptr_eq(&self.pool, &pool.fence_snapshot())
            || self.samples.root.as_path() != pool.root()
            || self.manifest != pool.manifest_seq()
            || fence.tablet_id != request.tablet_id
            || coverage.tablet_id != request.tablet_id
            || self.checkpoint != fence.checkpoint_cut_seq
            || self.group != coverage.scope_group
            || self.slots != fence.slot_range
            || self.slots != coverage.slot_range
        {
            return Err(ColdIndexError::StaleIndex.into());
        }
        Ok(())
    }

    fn read_hot(
        &self,
        series: &[SeriesId],
        request: L1Window,
        limits: &mut ColdBatchLimits,
    ) -> Result<HotSamples> {
        // The pool-wide admission cap must still be intact when pinning
        // both views. Debit the L0 files before opening them.
        spend(&mut limits.window.max_parts, self.samples.view.l0.len())?;
        charge::<ColdBatchSeries>(&mut limits.window, series.len())?;
        // Only query_batch knows the selected L1 union. It checks all of
        // those rows (including exemplars) against the remaining allowance.
        let mut rows = self.samples.reserve_rows(
            &mut limits.window,
            &[],
            Some(&mut limits.query.max_index_blocks),
        )?;
        let (l0_pages, staging_rows) =
            self.samples
                .read_hot(series, request, &mut limits.window, &mut rows)?;
        let reserved = self.reserve_cold(series, request, &rows, limits)?;
        Ok(HotSamples {
            rows,
            l0_pages,
            staging_rows,
            reserved,
        })
    }

    fn reserve_cold(
        &self,
        series: &[SeriesId],
        request: L1Window,
        hot: &[TimedSample],
        limits: &mut ColdBatchLimits,
    ) -> Result<Reservation> {
        let window = &mut limits.window;
        let mut present = [false; MAX_BATCH_SERIES];
        for (i, id) in series.iter().enumerate() {
            present[i] = hot.iter().any(|row| row.series_id == *id);
        }
        let active = present.iter().filter(|&&v| v).count();
        if active > window.max_series_quota {
            return Err(ColdWindowError::Read(
                WindowQueryError::SeriesQuotaExceeded {
                    scope_id: request.scope_id,
                    query_window: request.range,
                    active_series: active,
                    max_series_quota: window.max_series_quota,
                },
            ));
        }

        // query_batch counts even unrequested visible L1 series but does
        // not expose their IDs or count. Reserve every distinct hot ID
        // except a proved overlap. A mere intersection with a sparse time
        // range is insufficient: require an actual endpoint and a fully
        // visible part. Confirm the witness in the returned rows as well.
        let mut shared = [false; MAX_BATCH_SERIES];
        let mut slots = active;
        let mut samples = 0_u64;
        let view = &self.samples.view;
        let range = request.range.min_ts..=request.range.max_ts;
        for (id, _) in &view.l1 {
            let part = view.l1_parts.get(id).ok_or(ColdIndexError::StaleIndex)?;
            samples = samples
                .saturating_add(part.sample_count)
                .min(window.max_selected_rows);
            let bounds = &part.series_time_bounds;
            // If even one different L1 series per remaining row would fit,
            // preserve the entire probe allowance for the public planner.
            if slots == 0
                || (window.max_series_quota - slots) as u64 >= window.max_selected_rows
                || !part.is_fully_visible_at(request.watermark)
                || bounds.block_count() > limits.query.max_index_blocks
            {
                continue;
            }
            spend(&mut limits.query.max_index_blocks, bounds.block_count())?;
            let index = bounds.view();
            for (i, &sid) in series.iter().enumerate() {
                if present[i]
                    && !shared[i]
                    && index.lookup(sid).is_some_and(|times| {
                        range.contains(&times.min_ts) || range.contains(&times.max_ts)
                    })
                {
                    shared[i] = true;
                    slots -= 1;
                }
            }
        }
        spend(&mut window.max_series_quota, slots)?;

        // Bound the additional merge slots by both the pinned sample
        // count and what could fit beside one cold float per slot. A cold
        // result that needs more slots is discarded before building a map.
        let per_row = size_of::<((SeriesId, i64), TimedSample)>() + 2 * size_of::<TimedSample>();
        let cold_rows = samples.min((window.max_payload_bytes / per_row) as u64) as usize;
        charge_merge(window, cold_rows)?;
        Ok(Reservation { cold_rows, shared })
    }
}

struct Reservation {
    cold_rows: usize,
    shared: [bool; MAX_BATCH_SERIES],
}

impl Reservation {
    fn merge(
        mut self,
        series: &[SeriesId],
        cold: &mut ColdBatchWindow,
        hot: Vec<TimedSample>,
    ) -> Result<()> {
        if cold.series.len() != series.len() {
            return Err(ColdIndexError::StaleIndex.into());
        }
        for (i, item) in cold.series.iter().enumerate() {
            if item.series_id != series[i] || (self.shared[i] && item.samples.is_empty()) {
                return Err(ColdIndexError::StaleIndex.into());
            }
            spend(&mut self.cold_rows, item.samples.len())?;
        }
        // The archive reader already resolved ties in ascending part ID.
        // Equal origins are last-wins, so keep L0 page order followed by
        // the original staging append order, just like DiskCommittedReadView.
        let mut rows = BTreeMap::<SeriesId, BTreeMap<_, _>>::new();
        let archived = cold
            .series
            .iter_mut()
            .flat_map(|s| std::mem::take(&mut s.samples));
        for row in archived.chain(hot) {
            upsert_lww(rows.entry(row.series_id).or_default(), row);
        }
        for item in &mut cold.series {
            let winners = rows.remove(&item.series_id).unwrap_or_default();
            item.samples
                .try_reserve_exact(winners.len())
                .map_err(|_| ColdIndexError::QueryBudget)?;
            item.samples.extend(winners.into_values());
        }
        Ok(())
    }
}

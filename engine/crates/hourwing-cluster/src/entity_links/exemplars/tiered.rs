// SPDX-License-Identifier: Apache-2.0
//! Explicit Pod trace references at one local pool's current committed cut.
//! The ordinary checkpoint-only reader and the write path remain independent.

pub mod batch;
pub mod segments;

use super::{
    consistent_uids, identifier, DataLink, ExemplarBudget, ExemplarGrant, ExemplarLink,
    ExemplarLinks, ExemplarPlan, LinkError, MetricPoint, Result, SPAN_LEN, TRACE_LEN,
};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{EntitySelection, PodPlacement};
use hourwing_tablet_contract::{
    Clock, ReadWatermark, ReplicaSeriesDirectory, ScopeGroupId, SlotRange, TabletRole, TabletSeq,
    TimedExemplar,
};
use hourwing_tablet_store::{
    l1_part::{
        cold::{DirectoryObjects, PartObjects},
        tiered_read::{L1Window, WindowLimits},
    },
    store_pool::cold_index::{
        window::{ColdWindowError, ColdWindowIndex, ColdWindowSource},
        ColdIndexBudget, ColdIndexError, ColdL1Scope, ColdQueryBudget,
    },
    PersistentTabletPool, SharedPoolLock, TabletFenceSnapshot, WindowQueryError,
};
use std::cell::Cell;
use std::mem::size_of;
use std::sync::{Arc, Weak};
use std::time::Instant;

/// One index build and one output plan. [ExemplarLinks::read_tiered_segments]
/// splits the native query and window allowances across paths. The smaller of
/// `links.max_scanned` and `limits.max_selected_rows` applies before filtering
/// and deduplication across staging, L0 and L1 (including selected samples).
/// Native payload and object limits are separate from link output bytes.
#[derive(Clone, Copy, Debug)]
pub struct TieredExemplarBudget {
    pub links: ExemplarBudget,
    pub index: ColdIndexBudget,
    pub query: ColdQueryBudget,
    pub limits: WindowLimits,
}

impl TieredExemplarBudget {
    fn admit(&mut self, grant: ExemplarGrant<'_>, window: L1Window, limit: usize) -> Result<usize> {
        let max = ExemplarBudget::MAX;
        let scans = self.links.max_scanned.min(max.max_scanned);
        self.limits.max_selected_rows = self.limits.max_selected_rows.min(scans as u64);
        let count = self.links.max_links.min(max.max_links).min(limit);
        let bytes = self.links.max_output_bytes.min(max.max_output_bytes);
        if window.range.max_ts.saturating_sub(window.range.min_ts) >= 86_400_000
            || self.limits.max_selected_rows == 0
            || count == 0
            || bytes < size_of::<ExemplarPlan<'_>>()
        {
            return Err(LinkError::Budget);
        }
        Ok(count.min((bytes - size_of::<ExemplarPlan<'_>>()) / Self::link_bytes(grant)))
    }

    fn link_bytes(grant: ExemplarGrant<'_>) -> usize {
        size_of::<ExemplarLink<'_>>()
            + grant.owner.namespace.len()
            + grant.owner.cluster.map_or(0, str::len)
            + grant.pod_uid.len()
            + TRACE_LEN
            + SPAN_LEN
    }
}

// Hand the authorization lock directly to the native pin. Releasing and
// reacquiring it here could allow a newly historical cut to reach object I/O.
// The reader drops this first guard before I/O and reacquires for validation.
struct AuthorizedPool<'a, C: Clock, L: SharedPoolLock<RealFs, C>> {
    pool: &'a L,
    first: Cell<Option<L::Guard<'a>>>,
}

impl<'a, C: Clock, L: SharedPoolLock<RealFs, C>> SharedPoolLock<RealFs, C>
    for AuthorizedPool<'a, C, L>
{
    type Guard<'b>
        = L::Guard<'a>
    where
        Self: 'b;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        self.first
            .take()
            .unwrap_or_else(|| self.pool.lock_exclusive())
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        self.first.take().or_else(|| self.pool.try_lock_exclusive())
    }
}

// Match process-local identities even on a same-path reopen. A manifest
// publication can replace the sources without advancing either watermark.
struct Evidence {
    pool: Arc<TabletFenceSnapshot>,
    directory: Weak<ReplicaSeriesDirectory>,
    reset: u64,
    group: ScopeGroupId,
    slots: SlotRange,
    role: TabletRole,
    durable: TabletSeq,
    checkpoint: TabletSeq,
    manifest: u64,
}

impl Evidence {
    fn unchanged(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.pool, &other.pool)
            && self.directory.ptr_eq(&other.directory)
            && self.reset == other.reset
            && self.group == other.group
            && self.slots == other.slots
            && self.role == other.role
            && self.durable == other.durable
            && self.checkpoint == other.checkpoint
            && self.manifest == other.manifest
    }
}

// A single clipped request. Its witnesses all go through the same native
// reader and conflict checks, including when a plan spans several paths.
struct AuthorizedWindow<'a, 'g> {
    grant: ExemplarGrant<'g>,
    window: L1Window,
    placement: PodPlacement<'a>,
    selected: &'a EntitySelection<'a>,
    budget: TieredExemplarBudget,
    capacity: usize,
}

fn read_error(error: ColdWindowError) -> LinkError {
    match error {
        ColdWindowError::Index(ColdIndexError::BuildBudget | ColdIndexError::QueryBudget)
        | ColdWindowError::Read(WindowQueryError::SeriesQuotaExceeded { .. }) => LinkError::Budget,
        // Native contract failures can also mean missing or mismatched
        // receipts. Never include storage diagnostics in a link response.
        _ => LinkError::Unavailable,
    }
}

impl ExemplarLinks<'_> {
    fn validate_grant(&self, grant: ExemplarGrant<'_>, window: L1Window) -> Result<()> {
        if grant.owner != self.owner
            || grant.tablet != self.tablet
            || grant.series_id != self.series.series_id
            || window.tablet_id != self.tablet
            || window.scope_id != self.owner.scope
            || !grant.window.contains_range(window.range)
        {
            return Err(LinkError::Forbidden);
        }
        if window.range.min_ts > window.range.max_ts || !identifier(grant.pod_uid) {
            return Err(LinkError::InvalidInput);
        }
        Ok(())
    }

    fn start_tiered<S: PartObjects>(
        &self,
        grant: ExemplarGrant<'_>,
        window: L1Window,
        source: &ColdWindowSource<'_, S>,
        budget: &mut TieredExemplarBudget,
    ) -> Result<(usize, impl Fn() -> Result<()> + Copy)> {
        let start = Instant::now();
        self.validate_grant(grant, window)?;
        let capacity = budget.admit(grant, window, self.limit)?;
        let timeout = budget.links.timeout.min(ExemplarBudget::MAX.timeout);
        let check = move || {
            if start.elapsed() >= timeout {
                Err(LinkError::Budget)
            } else {
                Ok(())
            }
        };
        check()?;
        if source
            .tier
            .cache_stats()
            .is_none_or(|s| s.budget_bytes != 0)
        {
            return Err(LinkError::InvalidInput);
        }
        Ok((capacity, check))
    }

    /// Use a RealFs serving pool opened with `open_product`. The request must
    /// equal the current installed epoch and committed sequence, and fit one
    /// confirmed placement in full. No clipping across gaps or UID changes.
    /// Committed staging is visible even before checkpoint. A durable suffix
    /// above the cut consumes scan budget but supplies no references.
    ///
    /// Supply a separate, empty local projection and a DirectoryObjects tier
    /// started with cache statistics and zero cache bytes. Every selected L1
    /// must bind to the retained original and read back from the archive.
    /// A synchronous read can finish late, in which case discard the plan.
    pub fn read_tiered<'g, C: Clock>(
        &self,
        grant: ExemplarGrant<'g>,
        pool: &impl SharedPoolLock<RealFs, C>,
        window: L1Window,
        source: ColdWindowSource<'_, DirectoryObjects>,
        mut budget: TieredExemplarBudget,
    ) -> Result<ExemplarPlan<'g>> {
        let (capacity, check) = self.start_tiered(grant, window, &source, &mut budget)?;
        let guard = pool.lock_exclusive();
        check()?;
        let (before, selected, placement) = self.authorize(&guard, grant, window)?;
        if guard.root() == source.local_root {
            return Err(LinkError::InvalidInput);
        }
        let index = guard
            .build_cold_window_index(
                ColdL1Scope {
                    tablet_id: self.tablet,
                    scope_id: self.owner.scope,
                    watermark: window.watermark,
                },
                budget.index,
            )
            .map_err(|e| read_error(e.into()))?;
        check()?;
        let mut plan = ExemplarPlan {
            tablet: self.tablet,
            watermark: window.watermark,
            links: Vec::new(),
        };
        self.append_tiered(
            AuthorizedWindow {
                grant,
                window,
                placement,
                selected: &selected,
                budget,
                capacity,
            },
            &AuthorizedPool::<C, _> {
                pool,
                first: Cell::new(Some(guard)),
            },
            &index,
            source,
            &mut plan,
            check,
        )?;
        drop(selected);
        let guard = pool.lock_exclusive();
        check()?;
        let (after, _, current) = self.authorize(&guard, grant, window)?;
        if !before.unchanged(&after) || placement != current || guard.is_poisoned() {
            return Err(LinkError::Unavailable);
        }
        check()?;
        Ok(plan)
    }

    fn append_tiered<'g, C: Clock>(
        &self,
        authorized: AuthorizedWindow<'_, 'g>,
        pool: &impl SharedPoolLock<RealFs, C>,
        index: &ColdWindowIndex,
        source: ColdWindowSource<'_, DirectoryObjects>,
        plan: &mut ExemplarPlan<'g>,
        check: impl Fn() -> Result<()>,
    ) -> Result<()> {
        let AuthorizedWindow {
            grant,
            window,
            placement,
            selected,
            budget,
            capacity,
        } = authorized;
        let rows = index
            .query_tiered_exemplars(
                pool,
                grant.series_id,
                window,
                source,
                budget.query,
                budget.limits,
            )
            .map_err(read_error)?;
        check()?;
        if rows.watermark != window.watermark
            || rows.series_id != grant.series_id
            || rows.l1.archive_bindings != rows.l1.touched_parts
            || rows.l1.archived_parts != rows.l1.touched_parts
            || rows.l1.local_parts != 0
        {
            return Err(LinkError::Unavailable);
        }
        self.record_tiered(grant, window, rows.exemplars, plan, capacity, |row| {
            check()?;
            Ok(selected.placement_at(row.series_id, row.timestamp_ms) == Some(placement))
        })
    }

    fn record_tiered<'g>(
        &self,
        grant: ExemplarGrant<'g>,
        window: L1Window,
        rows: Vec<TimedExemplar>,
        plan: &mut ExemplarPlan<'g>,
        capacity: usize,
        confirmed: impl Fn(&TimedExemplar) -> Result<bool>,
    ) -> Result<()> {
        // record checks adjacent targets at one instant. Reject any break
        // in the native time order before it could hide a conflict.
        let mut earliest = window.range.min_ts;
        for row in rows {
            let ts = row.timestamp_ms;
            if !confirmed(&row)?
                || row.series_id != self.series.series_id
                || !(earliest..=window.range.max_ts).contains(&ts)
                || row.origin < self.series.first_origin
                || !row.origin.is_visible_at(window.watermark)
            {
                return Err(LinkError::Unavailable);
            }
            earliest = ts;
            let link = DataLink {
                owner: grant.owner,
                pod_uid: grant.pod_uid,
                window: window.range,
                binding: self.binding,
                confirmed_by: MetricPoint {
                    series_id: row.series_id,
                    timestamp_ms: ts,
                },
            };
            plan.record(link, &row, capacity)?;
        }
        Ok(())
    }

    fn authorize<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        grant: ExemplarGrant<'_>,
        window: L1Window,
    ) -> Result<(Evidence, EntitySelection<'_>, PodPlacement<'_>)> {
        let (evidence, directory) = self.snapshot(pool, window)?;
        let selected = self.select(&directory, window.watermark, grant.pod_uid, window.range)?;
        if !selected
            .windows(grant.series_id)
            .eq(std::iter::once(window.range))
        {
            return Err(LinkError::Unknown);
        }
        let placement = selected
            .placement_at(grant.series_id, window.range.min_ts)
            .ok_or(LinkError::Unknown)?;
        if placement.owner != grant.owner
            || placement.pod_uid != grant.pod_uid
            || !consistent_uids(self.series, placement)
        {
            return Err(LinkError::Unknown);
        }
        Ok((evidence, selected, placement))
    }

    fn snapshot<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        window: L1Window,
    ) -> Result<(Evidence, Arc<ReplicaSeriesDirectory>)> {
        let unavailable = |_| LinkError::Unavailable;
        let fence = pool.tablet_fence_state(self.tablet).map_err(unavailable)?;
        let coverage = pool.tablet_coverage(self.tablet).map_err(unavailable)?;
        if pool.is_poisoned()
            || fence.tablet_id != self.tablet
            || fence.donor_clamp.is_some()
            || coverage.tablet_id != self.tablet
            || coverage.epoch != window.watermark.epoch
            || coverage.slot_range != fence.slot_range
            || fence.installed_epoch != fence.fenced_epoch
            || ReadWatermark::new(fence.installed_epoch, fence.committed_seq) != window.watermark
            || fence.durable_seq < fence.committed_seq
            || fence.checkpoint_cut_seq > fence.durable_seq
        {
            return Err(LinkError::Unavailable);
        }
        coverage
            .require_local_query_complete(fence.committed_seq, window.range)
            .map_err(unavailable)?;
        let directory = match fence.role {
            TabletRole::Primary => {
                pool.primary_resolve_snapshot(self.tablet)
                    .map_err(unavailable)?
                    .2
            }
            TabletRole::Secondary => pool
                .secondary_directory(self.tablet, fence.installed_epoch)
                .ok_or(LinkError::Unavailable)?,
            _ => return Err(LinkError::Unavailable),
        };
        let evidence = Evidence {
            pool: pool.fence_snapshot(),
            directory: Arc::downgrade(&directory),
            reset: pool
                .tablet_directory_reset_gen(self.tablet)
                .map_err(unavailable)?,
            group: coverage.scope_group,
            slots: fence.slot_range,
            role: fence.role,
            durable: fence.durable_seq,
            checkpoint: fence.checkpoint_cut_seq,
            manifest: pool.manifest_seq(),
        };
        Ok((evidence, directory))
    }
}

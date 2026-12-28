// SPDX-License-Identifier: Apache-2.0
//! Explicit, local Pod UID reads. The bitmap grants one series and one
//! interval. The existing tiered reader owns all storage I/O and merging.

mod segments;

use super::TieredSeriesSamples;
use crate::l1_part::{
    cold::PartObjects,
    tiered_read::{L1Window, WindowLimits},
};
use crate::store_pool::cold_index::{
    window::{
        entity::{ColdPodError, ColdPodRequest},
        ColdWindowError, ColdWindowSource,
    },
    ColdIndexError, ColdL1Index, ColdQueryBudget,
};
use crate::{PersistentTabletPool, SharedPoolLock};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityBitmap, EntityError, EntityHistory, EntityQuery, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, ContractError, MonoInstant, ReplicaSeriesDirectory, SeriesId, TabletRole, TabletSeq,
    TimeRange,
};
use std::cell::Cell;
use std::sync::Arc;

type Result<T> = std::result::Result<T, ColdPodError>;

/// Only `covered` is confirmed for this Pod on this tablet. An empty sample
/// vector inside that interval is distinct from a missing authorization.
#[derive(Debug)]
pub struct TieredPodSamples<'a> {
    pub request: ColdPodRequest<'a>,
    pub covered: TimeRange,
    pub placement: PodPlacement<'a>,
    pub series: TieredSeriesSamples,
}

impl TieredPodSamples<'_> {
    /// Unconfirmed prefix and suffix, including single milliseconds.
    pub fn unconfirmed_ranges(&self) -> [Option<TimeRange>; 2] {
        let requested = self.request.window.range;
        let prefix = TimeRange::half_open(requested.min_ts, self.covered.min_ts).ok();
        let suffix = self
            .covered
            .max_ts
            .checked_add(1)
            .and_then(|start| TimeRange::inclusive(start, requested.max_ts).ok());
        [prefix, suffix]
    }
}

impl ColdL1Index {
    /// Read one exact metric using the caller's authoritative scoped history.
    /// Build this index for the exact requested cut in the installed epoch.
    /// Every selected L1 part needs a verified receipt, even on a local hit.
    /// No fallback to an address, another interval or an ordinary scan.
    ///
    /// `max_entity_bytes` covers bitmap construction and selection. The same
    /// pool-wide part and staging caps as `query_tiered_samples` apply before
    /// the entity pin. One clipped read uses the entire planner and window
    /// budgets. The absolute deadline on `clock` spans both steps. A synchronous
    /// read already in flight can finish, but its late result is discarded.
    #[allow(clippy::too_many_arguments)]
    pub fn query_tiered_pod_samples<'a, C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        history: &'a EntityHistory,
        request: ColdPodRequest<'a>,
        source: ColdWindowSource<'_, S>,
        budget: ColdQueryBudget,
        limits: WindowLimits,
        max_entity_bytes: usize,
        clock: &dyn Clock,
        deadline: MonoInstant,
    ) -> Result<TieredPodSamples<'a>> {
        let check_time = || -> Result<()> {
            if clock.now() >= deadline {
                return Err(
                    ContractError::InvalidArgument("tiered Pod read deadline exceeded").into(),
                );
            }
            Ok(())
        };
        check_time()?;
        let window = request.window;
        if request.owner.scope != window.scope_id {
            return Err(EntityError::ScopeMismatch.into());
        }
        if request.pod_uid.is_empty() || request.metric.is_empty() {
            return Err(EntityError::InvalidInput.into());
        }
        TimeRange::inclusive(window.range.min_ts, window.range.max_ts)?;
        let (stamp, directory, view) = {
            let guard = pool.lock_exclusive();
            check_time()?;
            let (stamp, directory) = Stamp::capture::<C>(&guard, window)?;
            let (l0, l1, ..) = guard.part_and_retry_counts();
            if l0.saturating_add(l1) > limits.max_parts as u64
                || guard.maintenance_backlog().0 > limits.max_selected_rows
            {
                return Err(ColdWindowError::Index(ColdIndexError::QueryBudget).into());
            }
            let view = guard.open_selected_read_view(
                window.tablet_id,
                window.scope_id,
                window.watermark,
                &[window.range],
            )?;
            (stamp, directory, view)
        };
        check_time()?;
        let query = EntityQuery {
            entity: Entity::Pod(request.pod_uid),
            metric: request.metric,
            labels: &[],
            max_bytes: max_entity_bytes,
        };
        let bitmap = view.entity_bitmap(history, query.entity, max_entity_bytes)?;
        drop(view);
        check_time()?;
        let grant = Grant::select(&bitmap, &directory, request, query)?;
        let clipped = L1Window {
            range: grant.range,
            ..window
        };

        // Recheck after off-lock selection. Hand the checked guard directly
        // to the reader so a changed directory cannot authorize even one GET.
        check_time()?;
        let guard = pool.lock_exclusive();
        stamp.revalidate::<C>(&guard, &directory, clipped)?;
        check_time()?;
        let series = self.query_tiered_samples(
            &CheckedPool::<C, _> {
                pool,
                first: Cell::new(Some(guard)),
            },
            grant.id,
            clipped,
            source,
            budget,
            limits,
        )?;
        check_time()?;
        if series.l1.archive_bindings != series.l1.touched_parts {
            return Err(ColdPodError::MissingReceipt);
        }
        if series.watermark != window.watermark || series.series_id != grant.id {
            return Err(ColdPodError::StaleSnapshot);
        }
        for sample in &series.samples {
            check_time()?;
            if sample.series_id != grant.id
                || !sample.origin.is_visible_at(window.watermark)
                || !(grant.range.min_ts..=grant.range.max_ts).contains(&sample.timestamp_ms)
                || bitmap.placement_at(sample.series_id, sample.timestamp_ms)
                    != Some(grant.placement)
            {
                return Err(ContractError::CorruptFormat("unbound tiered Pod sample").into());
            }
        }
        let guard = pool.lock_exclusive();
        stamp.revalidate::<C>(&guard, &directory, clipped)?;
        check_time()?;
        Ok(TieredPodSamples {
            request,
            covered: grant.range,
            placement: grant.placement,
            series,
        })
    }
}

struct Grant<'a> {
    id: SeriesId,
    range: TimeRange,
    placement: PodPlacement<'a>,
}

impl<'a> Grant<'a> {
    fn select(
        bitmap: &EntityBitmap<'a>,
        directory: &Arc<ReplicaSeriesDirectory>,
        request: ColdPodRequest<'a>,
        query: EntityQuery<'_>,
    ) -> Result<Self> {
        let window = request.window;
        let ids = bitmap.select_ids(
            directory,
            window.scope_id,
            window.watermark,
            window.range,
            query,
        )?;
        let id = match ids.as_slice() {
            [] => return Err(ColdPodError::UnknownBinding),
            [id] => *id,
            _ => return Err(ColdPodError::MultipleSeries),
        };
        let mut ranges = bitmap.windows(id);
        let range = ranges.next().ok_or(ColdPodError::UnknownBinding)?;
        if ranges.next().is_some() {
            return Err(ColdPodError::MultipleIntervals);
        }
        let placement = bitmap
            .placement_at(id, range.min_ts)
            .ok_or(ColdPodError::UnknownBinding)?;
        if placement.owner != request.owner || placement.pod_uid != request.pod_uid {
            return Err(EntityError::ScopeMismatch.into());
        }
        let validity = match placement.until_ms {
            Some(end) => TimeRange::half_open(placement.from_ms, end)?,
            None => TimeRange::inclusive(placement.from_ms, i64::MAX)?,
        };
        if validity.intersect(window.range) != Some(range)
            || bitmap.placement_at(id, range.max_ts) != Some(placement)
        {
            return Err(EntityError::AmbiguousHistory.into());
        }
        // The bitmap checked Pod aliases and both UID labels. An explicit
        // upstream UID must also agree with this particular path.
        let mut consistent = true;
        let found = directory.visit_labels(id, |name, value| {
            consistent = match name {
                "deployment_uid" => value == placement.deployment_uid,
                "replicaset_uid" | "replica_set_uid" => value == placement.replica_set_uid,
                "node_uid" => value == placement.node_uid,
                _ => true,
            };
            consistent
        });
        if !found || !consistent {
            return Err(EntityError::AmbiguousHistory.into());
        }
        Ok(Self {
            id,
            range,
            placement,
        })
    }
}

// The bitmap pin and the tiered pin must describe the same publication.
// A manifest change on another tablet can conservatively require a retry.
#[derive(PartialEq)]
struct Stamp {
    manifest: u64,
    generation: u64,
    role: TabletRole,
    committed: TabletSeq,
    durable: TabletSeq,
    checkpoint: TabletSeq,
}

impl Stamp {
    fn capture<C: Clock>(
        pool: &PersistentTabletPool<RealFs, C>,
        window: L1Window,
    ) -> Result<(Self, Arc<ReplicaSeriesDirectory>)> {
        let tablet = window.tablet_id;
        let fence = pool.tablet_fence_state(tablet)?;
        let coverage = pool.tablet_coverage(tablet)?;
        let cut = window.watermark;
        if pool.is_poisoned()
            || fence.tablet_id != tablet
            || coverage.tablet_id != tablet
            || coverage.slot_range != fence.slot_range
            || coverage.epoch != cut.epoch
            || fence.donor_clamp.is_some()
            || fence.installed_epoch != cut.epoch
            || fence.fenced_epoch != cut.epoch
            || fence.committed_seq < cut.committed_seq
            || fence.durable_seq < fence.committed_seq
        {
            return Err(ColdPodError::StaleSnapshot);
        }
        let directory = match fence.role {
            TabletRole::Primary => pool.primary_resolve_snapshot(tablet)?.2,
            TabletRole::Secondary => pool
                .secondary_directory(tablet, cut.epoch)
                .ok_or(ColdPodError::StaleSnapshot)?,
            _ => return Err(ColdPodError::StaleSnapshot),
        };
        let stamp = Self {
            manifest: pool.manifest_seq(),
            generation: pool.tablet_directory_reset_gen(tablet)?,
            role: fence.role,
            committed: fence.committed_seq,
            durable: fence.durable_seq,
            checkpoint: fence.checkpoint_cut_seq,
        };
        Ok((stamp, directory))
    }

    fn revalidate<C: Clock>(
        &self,
        pool: &PersistentTabletPool<RealFs, C>,
        directory: &Arc<ReplicaSeriesDirectory>,
        clipped: L1Window,
    ) -> Result<()> {
        let (current, live) = Self::capture(pool, clipped)?;
        if *self != current || !Arc::ptr_eq(directory, &live) {
            return Err(ColdPodError::StaleSnapshot);
        }
        pool.tablet_coverage(clipped.tablet_id)?
            .require_local_query_complete(clipped.watermark.committed_seq, clipped.range)?;
        Ok(())
    }
}

// The first lock belongs to the tiered reader's snapshot block. It drops
// before I/O. Later acquisitions, including revalidation, take a fresh lock.
struct CheckedPool<'a, C: Clock, L: SharedPoolLock<RealFs, C>> {
    pool: &'a L,
    first: Cell<Option<L::Guard<'a>>>,
}

impl<'a, C: Clock, L: SharedPoolLock<RealFs, C>> SharedPoolLock<RealFs, C>
    for CheckedPool<'a, C, L>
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

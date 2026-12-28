// SPDX-License-Identifier: Apache-2.0
//! Opt-in Pod UID reads over a single sealed L1+ metric series. The caller
//! supplies an authorized request and authoritative, scoped ownership history.
//! No endpoint fallback, staging, L0, exemplars or cross-tablet coverage.

pub mod metrics;
pub mod segments;

use super::{ColdWindowAccess, ColdWindowError, ColdWindowIndex, ColdWindowSource};
use crate::l1_part::{
    cold::PartObjects,
    tiered_read::{L1Window, WindowLimits},
};
use crate::store_pool::cold_index::{
    ColdIndexBudget, ColdIndexError, ColdL1Scope, ColdQueryBudget,
};
use crate::store_pool::SelectedReadView;
use crate::{PersistentTabletPool, SharedPoolLock};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityBitmap, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, ContractError, ReplicaSeriesDirectory, SeriesId, TabletRole, TimeRange, TimedSample,
};
use std::sync::{Arc, Weak};

#[derive(Clone, Copy, Debug)]
pub struct ColdPodRequest<'a> {
    pub window: L1Window,
    pub owner: EntityScope<'a>,
    pub pod_uid: &'a str,
    pub metric: &'a str,
}

#[derive(Clone, Copy, Debug)]
pub struct ColdPodBudget {
    /// Also cap the L0 + L1 catalog count before opening a selected view.
    /// The public pin counters conservatively include the whole pool.
    pub index: ColdIndexBudget,
    pub max_staging_rows: u64,
    /// Entity bitmap build and lookup, separate from the caller's history.
    pub max_entity_bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ColdPodError {
    Entity(EntityError),
    Cold(ColdWindowError),
    /// No confirmed posting for this UID, exact metric and interval.
    UnknownBinding,
    MultipleSeries,
    MultipleIntervals,
    StaleSnapshot,
    MissingReceipt,
}

impl From<EntityError> for ColdPodError {
    fn from(error: EntityError) -> Self {
        Self::Entity(error)
    }
}

impl From<ColdWindowError> for ColdPodError {
    fn from(error: ColdWindowError) -> Self {
        Self::Cold(error)
    }
}

impl From<ContractError> for ColdPodError {
    fn from(error: ContractError) -> Self {
        Self::Cold(error.into())
    }
}

/// Only samples inside `covered_l1` have been checked. Any prefix or suffix
/// of the requested window outside it is unconfirmed for this Pod. Even an
/// empty result says nothing about staging, L0, exemplars or other tablets.
#[derive(Debug)]
pub struct ColdPodSamples<'a> {
    pub request: ColdPodRequest<'a>,
    pub covered_l1: TimeRange,
    pub placement: PodPlacement<'a>,
    pub series_id: SeriesId,
    pub samples: Vec<TimedSample>,
    pub access: ColdWindowAccess,
}

impl ColdPodSamples<'_> {
    /// At most two unconfirmed ranges, in prefix and suffix order. Do not
    /// interpret them as zeroes or fill them from a reused address.
    pub fn unconfirmed_ranges(&self) -> [Option<TimeRange>; 2] {
        let requested = self.request.window.range;
        let prefix = TimeRange::half_open(requested.min_ts, self.covered_l1.min_ts).ok();
        let suffix = self
            .covered_l1
            .max_ts
            .checked_add(1)
            .and_then(|start| TimeRange::inclusive(start, requested.max_ts).ok());
        [prefix, suffix]
    }
}

/// An indivisible binding. A caller cannot pair a bitmap or bare SeriesId
/// from another tablet with this index, or widen the grant after preparation.
#[derive(Debug)]
pub struct ColdPodRead<'a> {
    index: ColdWindowIndex,
    directory: Weak<ReplicaSeriesDirectory>,
    request: ColdPodRequest<'a>,
    placement: PodPlacement<'a>,
    series_id: SeriesId,
    range: TimeRange,
}

impl<'a> ColdPodRead<'a> {
    /// Take the catalog, directory and selected pin under one lock. Require
    /// the current committed cut even though a selected pin alone can clamp
    /// a future cut and the cold reader alone can accept a historical cut.
    pub fn prepare<C: Clock>(
        pool: &impl SharedPoolLock<RealFs, C>,
        history: &'a EntityHistory,
        request: ColdPodRequest<'a>,
        budget: ColdPodBudget,
    ) -> Result<Self, ColdPodError> {
        let window = request.window;
        if request.owner.scope != window.scope_id {
            return Err(EntityError::ScopeMismatch.into());
        }
        if request.pod_uid.is_empty() || request.metric.is_empty() {
            return Err(EntityError::InvalidInput.into());
        }
        TimeRange::inclusive(window.range.min_ts, window.range.max_ts)?;
        let (index, directory, view) = {
            let guard = pool.lock_exclusive();
            let directory = current_directory::<C>(&guard, window)?;
            let (index, view) = budget.pin::<C>(&guard, window)?;
            (index, directory, view)
        };
        let bitmap = view.entity_bitmap(
            history,
            Entity::Pod(request.pod_uid),
            budget.max_entity_bytes,
        )?;
        drop(view);
        let (series_id, range, placement) =
            Self::binding(&bitmap, &directory, request, budget.max_entity_bytes)?;
        Ok(Self {
            index,
            directory: Arc::downgrade(&directory),
            request,
            placement,
            series_id,
            range,
        })
    }

    fn binding(
        bitmap: &EntityBitmap<'a>,
        directory: &Arc<ReplicaSeriesDirectory>,
        request: ColdPodRequest<'_>,
        max_bytes: usize,
    ) -> Result<(SeriesId, TimeRange, PodPlacement<'a>), ColdPodError> {
        let window = request.window;
        let query = EntityQuery {
            entity: Entity::Pod(request.pod_uid),
            metric: request.metric,
            labels: &[],
            max_bytes,
        };
        // select_ids verifies Arc identity, scope, cut and the entire pinned
        // window before testing exact, visible metric definitions.
        let ids = bitmap.select_ids(
            directory,
            window.scope_id,
            window.watermark,
            window.range,
            query,
        )?;
        let series_id = match ids.as_slice() {
            [] => return Err(ColdPodError::UnknownBinding),
            [id] => *id,
            _ => return Err(ColdPodError::MultipleSeries),
        };
        let mut ranges = bitmap.windows(series_id);
        let range = ranges.next().ok_or(ColdPodError::UnknownBinding)?;
        if ranges.next().is_some() {
            return Err(ColdPodError::MultipleIntervals);
        }
        let placement = bitmap
            .placement_at(series_id, range.min_ts)
            .ok_or(ColdPodError::UnknownBinding)?;
        if placement.owner != request.owner || placement.pod_uid != request.pod_uid {
            return Err(EntityError::ScopeMismatch.into());
        }
        // The bitmap has already checked Pod names, instances and Pod UIDs.
        // Reject any explicit upstream UID contradicting the returned path.
        let mut consistent = true;
        let found = directory.visit_labels(series_id, |name, value| {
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
        Ok((series_id, range, placement))
    }

    /// One clipped range and one query keep all planner and reader budgets
    /// global to the request. Every selected part needs a verified receipt,
    /// including hits in the trusted root. No partial answer on any error.
    pub fn read<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ColdWindowSource<'_, S>,
        budget: ColdQueryBudget,
        limits: WindowLimits,
    ) -> Result<ColdPodSamples<'a>, ColdPodError> {
        let manifest = self.check_snapshot(pool)?;
        let window = L1Window {
            range: self.range,
            ..self.request.window
        };
        // query_series checks the catalog identity and directory reset
        // generation under its own lock, then releases it before binding
        // originals and fetching objects. Reject a fork during that I/O too.
        let result =
            self.index
                .query_series(pool, self.series_id, window, source, budget, limits)?;
        // A concurrent L0 split can replace the catalog without advancing
        // the cut or changing any definition. The public manifest stamp is
        // pool-wide, so an unrelated publication can also require a retry.
        if self.check_snapshot(pool)? != manifest {
            return Err(ColdPodError::StaleSnapshot);
        }
        if result.access.archive_bindings != result.access.touched_parts {
            return Err(ColdPodError::MissingReceipt);
        }
        for sample in &result.samples {
            let ts = sample.timestamp_ms;
            if sample.series_id != self.series_id
                || !sample.origin.is_visible_at(window.watermark)
                || !(self.range.min_ts..=self.range.max_ts).contains(&ts)
                || ts < self.placement.from_ms
                || self.placement.until_ms.is_some_and(|end| ts >= end)
            {
                return Err(ContractError::CorruptFormat("unbound Pod sample").into());
            }
        }
        Ok(ColdPodSamples {
            request: self.request,
            covered_l1: self.range,
            placement: self.placement,
            series_id: self.series_id,
            samples: result.samples,
            access: result.access,
        })
    }

    fn check_snapshot<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
    ) -> Result<u64, ColdPodError> {
        let guard = pool.lock_exclusive();
        let live = current_directory::<C>(&guard, self.request.window)?;
        if !self.directory.ptr_eq(&Arc::downgrade(&live)) {
            return Err(ColdPodError::StaleSnapshot);
        }
        Ok(guard.manifest_seq())
    }
}

impl ColdPodBudget {
    fn pin<C: Clock>(
        self,
        pool: &PersistentTabletPool<RealFs, C>,
        window: L1Window,
    ) -> Result<(ColdWindowIndex, SelectedReadView<RealFs>), ColdPodError> {
        let (l0, l1, ..) = pool.part_and_retry_counts();
        if l0.saturating_add(l1) > self.index.max_catalog_parts as u64
            || pool.maintenance_backlog().0 > self.max_staging_rows
        {
            return Err(ColdWindowError::Index(ColdIndexError::BuildBudget).into());
        }
        let scope = ColdL1Scope {
            tablet_id: window.tablet_id,
            scope_id: window.scope_id,
            watermark: window.watermark,
        };
        let index = pool
            .build_cold_window_index(scope, self.index)
            .map_err(ColdWindowError::from)?;
        let view = pool.open_selected_read_view(
            window.tablet_id,
            window.scope_id,
            window.watermark,
            &[window.range],
        )?;
        Ok((index, view))
    }
}

fn current_directory<C: Clock>(
    pool: &PersistentTabletPool<RealFs, C>,
    window: L1Window,
) -> Result<Arc<ReplicaSeriesDirectory>, ColdPodError> {
    let tablet = window.tablet_id;
    let fence = pool.tablet_fence_state(tablet)?;
    let cut = window.watermark;
    if pool.is_poisoned()
        || fence.committed_seq != cut.committed_seq
        || fence.installed_epoch != cut.epoch
        || fence.fenced_epoch != cut.epoch
    {
        return Err(ColdPodError::StaleSnapshot);
    }
    match fence.role {
        TabletRole::Primary => Ok(pool.primary_resolve_snapshot(tablet)?.2),
        TabletRole::Secondary => pool
            .secondary_directory(tablet, cut.epoch)
            .ok_or(ColdPodError::StaleSnapshot),
        _ => Err(ColdPodError::StaleSnapshot),
    }
}

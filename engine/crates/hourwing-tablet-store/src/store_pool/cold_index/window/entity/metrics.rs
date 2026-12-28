// SPDX-License-Identifier: Apache-2.0
//! Opt-in restart reads for one Pod on one sealed L1+ route. Resolve all
//! metric grants before recovering any receipts. Never expose the directory's
//! other labels, exemplars, staging rows or L0 data.

mod estimate;
pub mod segments;

pub use estimate::ColdPodMetricsEstimate;

use super::{current_directory, ColdPodBudget, ColdPodError, ColdPodRead, ColdPodRequest};
use crate::l1_part::{
    cold::{ArchiveBudget, PartObjects},
    tiered_read::L1Window,
};
use crate::store_pool::cold_index::{
    receipts::{
        batch::{BatchReceiptLimits, BatchReceiptWork},
        ObjectReads, ReceiptSource,
    },
    window::{batch::MAX_BATCH_SERIES, ColdWindowAccess, ColdWindowIndex},
};
use crate::{PersistentTabletPool, SharedPoolLock};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityBitmap, EntityError, EntityHistory, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, ContractError, ReplicaSeriesDirectory, SeriesId, TabletRole, TimeRange, TimedSample,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::{Arc, Weak};

type Result<T> = std::result::Result<T, ColdPodError>;

#[derive(Clone, Copy, Debug)]
pub struct ColdPodMetricsRequest<'a> {
    pub window: L1Window,
    pub owner: EntityScope<'a>,
    pub pod_uid: &'a str,
    /// Distinct exact names in the desired result order.
    pub metrics: &'a [&'a str],
}

#[derive(Clone, Copy, Debug)]
pub struct ColdPodMetricsBudget {
    /// Charge the bitmap once and all metric lookups to max_entity_bytes.
    pub build: ColdPodBudget,
    /// Shared planner, catalog, recovery and reader limits, including
    /// unrequested rows and exemplars in the selected parts.
    pub receipts: BatchReceiptLimits,
    /// Combined GET count and encoded bytes across recovery and readback.
    pub objects: ArchiveBudget,
}

#[derive(Debug)]
pub struct ColdPodMetricSamples<'a> {
    pub metric: &'a str,
    pub series_id: SeriesId,
    /// Original committed LWW winners. An empty vector is an authorized
    /// definition with no visible sealed samples in the covered interval.
    pub samples: Vec<TimedSample>,
}

#[derive(Debug)]
pub struct ColdPodMetrics<'a> {
    pub owner: EntityScope<'a>,
    pub pod_uid: &'a str,
    /// The exact inclusive range and cut shared by every returned metric.
    pub covered_l1: L1Window,
    pub metrics: Vec<ColdPodMetricSamples<'a>>,
    pub access: ColdWindowAccess,
    pub work: BatchReceiptWork,
    pub recovery: ObjectReads,
    pub query: ObjectReads,
}

impl ColdPodMetricsRequest<'_> {
    fn validate(self, limit: usize) -> Result<()> {
        let window = self.window;
        TimeRange::inclusive(window.range.min_ts, window.range.max_ts)?;
        if self.owner.scope != window.scope_id {
            return Err(EntityError::ScopeMismatch.into());
        }
        if self.pod_uid.is_empty() || self.metrics.is_empty() {
            return Err(EntityError::InvalidInput.into());
        }
        if self.metrics.len() > limit.min(MAX_BATCH_SERIES) {
            return Err(EntityError::Budget.into());
        }
        for (i, &name) in self.metrics.iter().enumerate() {
            if name.is_empty() || self.metrics[..i].contains(&name) {
                return Err(EntityError::InvalidInput.into());
            }
        }
        Ok(())
    }

    fn same_route(self, grant: &ColdPodRequest<'_>) -> bool {
        grant.owner == self.owner
            && grant.pod_uid == self.pod_uid
            && grant.window.tablet_id == self.window.tablet_id
            && grant.window.scope_id == self.window.scope_id
            && grant.window.watermark == self.window.watermark
    }

    fn authorize(self, grants: &[ColdPodRequest<'_>], limit: usize) -> Result<()> {
        self.validate(limit)?;
        if grants.len() > MAX_BATCH_SERIES {
            return Err(EntityError::Budget.into());
        }
        for &name in self.metrics {
            let mut matching = grants.iter().filter(|g| g.metric == name);
            let grant = matching.next().ok_or(EntityError::ScopeMismatch)?;
            if matching.next().is_some()
                || !self.same_route(grant)
                || !grant.window.range.contains_range(self.window.range)
            {
                return Err(EntityError::ScopeMismatch.into());
            }
        }
        Ok(())
    }
}

impl ColdPodMetricsBudget {
    fn limits(self) -> BatchReceiptLimits {
        // Recovery and query must have identical uncached GET sets. Reserve
        // both phases before the first GET, including across repeated parts.
        let mut limits = self.receipts;
        limits.recovery.parts = limits.recovery.parts.min(self.objects.parts / 2);
        limits.recovery.bytes = limits.recovery.bytes.min(self.objects.bytes / 2);
        limits
    }
}

/// A single-use plan. No strong directory reference, selected pin or
/// archive receipt survives preparation.
pub struct ColdPodMetricsRead<'a> {
    snapshot: MetricSnapshot<'a>,
    binding: MetricBinding<'a>,
    limits: BatchReceiptLimits,
}

#[derive(Clone, Copy)]
enum RestartCandidates {
    WithExemplars,
    SamplesOnly,
}

struct MetricBinding<'a> {
    range: TimeRange,
    placement: PodPlacement<'a>,
    ids: Vec<SeriesId>,
}

struct MetricSnapshot<'a> {
    request: ColdPodMetricsRequest<'a>,
    index: ColdWindowIndex,
    directory: Weak<ReplicaSeriesDirectory>,
    directory_reset_gen: u64,
    manifest_seq: u64,
    role: TabletRole,
    bitmap: EntityBitmap<'a>,
}

// Native segment preparation and receipt recovery take their own locks.
// Check the exact directory *inside* those acquisitions as well. An
// uncommitted definition can fork it without changing the catalog or cut.
struct SnapshotPool<'p, 'a, L> {
    pool: &'p L,
    snapshot: &'p MetricSnapshot<'a>,
    stale: Cell<bool>,
}

impl<'p, 'a, L> SnapshotPool<'p, 'a, L> {
    fn new(pool: &'p L, snapshot: &'p MetricSnapshot<'a>) -> Self {
        Self {
            pool,
            snapshot,
            stale: Cell::new(false),
        }
    }

    fn check(&self) -> Result<()> {
        if self.stale.get() {
            return Err(ColdPodError::StaleSnapshot);
        }
        Ok(())
    }
}

impl<C: Clock, L: SharedPoolLock<RealFs, C>> SharedPoolLock<RealFs, C> for SnapshotPool<'_, '_, L> {
    type Guard<'g>
        = L::Guard<'g>
    where
        Self: 'g;

    fn lock_exclusive(&self) -> Self::Guard<'_> {
        let guard = self.pool.lock_exclusive();
        // The blocking trait cannot return a denial. Latch it across all
        // later checks, including a switch back to the original pool.
        if self.snapshot.live_directory::<C>(&guard).is_err() {
            self.stale.set(true);
        }
        guard
    }

    fn try_lock_exclusive(&self) -> Option<Self::Guard<'_>> {
        let guard = self.pool.try_lock_exclusive()?;
        if self.stale.get() || self.snapshot.live_directory::<C>(&guard).is_err() {
            self.stale.set(true);
            return None;
        }
        Some(guard)
    }
}

impl<'a> ColdPodMetricsRead<'a> {
    /// Supply authoritative history and an independent policy slice of at
    /// most MAX_BATCH_SERIES grants for this Pod. Each requested name needs
    /// exactly one grant covering the entire window on the same route and
    /// cut. Neither requested nor authorized names are physical IDs.
    pub fn prepare<C: Clock>(
        pool: &impl SharedPoolLock<RealFs, C>,
        history: &'a EntityHistory,
        grants: &[ColdPodRequest<'_>],
        request: ColdPodMetricsRequest<'a>,
        budget: ColdPodMetricsBudget,
    ) -> Result<Self> {
        request.authorize(grants, budget.receipts.batch.max_series)?;
        let window = request.window;
        let (snapshot, directory, remaining) =
            MetricSnapshot::pin(pool, history, request, budget.build)?;
        let bitmap = &snapshot.bitmap;
        let count = request.metrics.len();
        if count > remaining / METRIC_BYTES {
            return Err(EntityError::Budget.into());
        }

        let mut ids = Vec::with_capacity(count);
        let mut placement = None;
        for &metric in request.metrics {
            let single = ColdPodRequest {
                window,
                owner: request.owner,
                pod_uid: request.pod_uid,
                metric,
            };
            let (id, range, path) =
                ColdPodRead::binding(bitmap, &directory, single, bitmap.read_bytes())?;
            if range != window.range {
                return Err(ColdPodError::UnknownBinding);
            }
            if placement.is_some_and(|previous| previous != path)
                || bitmap.placement_at(id, range.max_ts) != Some(path)
                || ids.contains(&id)
            {
                return Err(EntityError::AmbiguousHistory.into());
            }
            placement = Some(path);
            ids.push(id);
        }
        Ok(Self {
            snapshot,
            binding: MetricBinding {
                range: window.range,
                placement: placement.ok_or(ColdPodError::UnknownBinding)?,
                ids,
            },
            limits: budget.limits(),
        })
    }

    /// Recover from retained originals with an independent empty projection
    /// and an exclusive, stats-enabled, zero-cache object tier. Read the
    /// union once and release only the authorized samples, all together.
    /// The union includes the exemplar supplement. See [`Self::read_samples_only`].
    pub fn read<C: Clock, S: PartObjects>(
        self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ReceiptSource<'_, S>,
    ) -> Result<ColdPodMetrics<'a>> {
        self.read_with(pool, source, RestartCandidates::WithExemplars)
    }

    /// Like [`Self::read`], skipping the exemplar supplement during both
    /// recovery and readback. Mixed and unverified sample candidates still
    /// cost a full part per phase. [`Self::estimate`] previews the default read.
    pub fn read_samples_only<C: Clock, S: PartObjects>(
        self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ReceiptSource<'_, S>,
    ) -> Result<ColdPodMetrics<'a>> {
        self.read_with(pool, source, RestartCandidates::SamplesOnly)
    }

    fn read_with<C: Clock, S: PartObjects>(
        self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ReceiptSource<'_, S>,
        candidates: RestartCandidates,
    ) -> Result<ColdPodMetrics<'a>> {
        self.snapshot
            .read_binding(pool, source, &self.binding, self.limits, candidates)
            .map(|(metrics, _)| metrics)
    }
}

// ID, narrowed grant and output header per metric and interval. The reader
// separately bounds the decoded payload, including variable-sized samples.
const METRIC_BYTES: usize = size_of::<SeriesId>()
    + size_of::<(SeriesId, L1Window)>()
    + size_of::<ColdPodMetricSamples<'static>>();

impl<'a> MetricSnapshot<'a> {
    fn pin<C: Clock>(
        pool: &impl SharedPoolLock<RealFs, C>,
        history: &'a EntityHistory,
        request: ColdPodMetricsRequest<'a>,
        build: ColdPodBudget,
    ) -> Result<(Self, Arc<ReplicaSeriesDirectory>, usize)> {
        let window = request.window;
        let (index, directory, view, directory_reset_gen, manifest_seq, role) = {
            let guard = pool.lock_exclusive();
            let directory = current_directory::<C>(&guard, window)?;
            let (index, view) = build.pin::<C>(&guard, window)?;
            (
                index,
                directory,
                view,
                guard.tablet_directory_reset_gen(window.tablet_id)?,
                guard.manifest_seq(),
                guard.tablet_fence_state(window.tablet_id)?.role,
            )
        };
        let max_bytes = build.max_entity_bytes;
        let bitmap = view.entity_bitmap(history, Entity::Pod(request.pod_uid), max_bytes)?;
        drop(view);
        // Charge the retained bitmap once and every scan's full scratch
        // allowance, even for definitions with no visible points.
        let retained = bitmap.retained_bytes();
        let remaining = (bitmap.read_bytes() - retained)
            .checked_mul(request.metrics.len())
            .and_then(|scans| (max_bytes - retained).checked_sub(scans))
            .ok_or(EntityError::Budget)?;
        let snapshot = Self {
            request,
            index,
            directory: Arc::downgrade(&directory),
            directory_reset_gen,
            manifest_seq,
            role,
            bitmap,
        };
        Ok((snapshot, directory, remaining))
    }

    fn live_directory<C: Clock>(
        &self,
        guard: &PersistentTabletPool<RealFs, C>,
    ) -> Result<Arc<ReplicaSeriesDirectory>> {
        let window = self.request.window;
        let live = current_directory::<C>(guard, window)?;
        let coverage = guard.tablet_coverage(window.tablet_id)?;
        if !self.directory.ptr_eq(&Arc::downgrade(&live))
            || guard.manifest_seq() != self.manifest_seq
            || guard.tablet_fence_state(window.tablet_id)?.role != self.role
            || guard.tablet_directory_reset_gen(window.tablet_id)? != self.directory_reset_gen
            || coverage.epoch != window.watermark.epoch
            || coverage.committed_seq != window.watermark.committed_seq
        {
            return Err(ColdPodError::StaleSnapshot);
        }
        Ok(live)
    }

    fn check_snapshot<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        bindings: &[MetricBinding<'_>],
    ) -> Result<()> {
        let window = self.request.window;
        let guard = pool.lock_exclusive();
        let live = self.live_directory::<C>(&guard)?;
        let coverage = guard.tablet_coverage(window.tablet_id)?;
        for binding in bindings {
            coverage.require_local_query_complete(window.watermark.committed_seq, binding.range)?;
        }
        drop(guard);
        for binding in bindings {
            if binding.ids.len() != self.request.metrics.len() {
                return Err(ColdPodError::StaleSnapshot);
            }
            for (&id, &metric) in binding.ids.iter().zip(self.request.metrics) {
                if !live.matches_metric_visible(id, window.scope_id, window.watermark, metric) {
                    return Err(ColdPodError::StaleSnapshot);
                }
            }
        }
        Ok(())
    }

    // Both the preview and read receive only the prepared IDs, narrowed
    // to the exact interval even when the original policy was wider.
    fn binding_grants(
        &self,
        binding: &MetricBinding<'_>,
    ) -> (L1Window, BTreeMap<SeriesId, L1Window>) {
        let window = L1Window {
            range: binding.range,
            ..self.request.window
        };
        let grants = binding.ids.iter().map(|&id| (id, window)).collect();
        (window, grants)
    }

    fn read_binding<C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ReceiptSource<'_, S>,
        binding: &MetricBinding<'a>,
        limits: BatchReceiptLimits,
        candidates: RestartCandidates,
    ) -> Result<(ColdPodMetrics<'a>, usize)> {
        self.check_snapshot(pool, std::slice::from_ref(binding))?;
        let (window, grants) = self.binding_grants(binding);
        let checked = SnapshotPool::new(pool, self);
        // limits.recovery already reserves both identical phases against
        // the remaining object budget, including earlier segments' charges.
        let result = match candidates {
            RestartCandidates::WithExemplars => self.index.query_batch_with_receipts::<C, S>(
                &checked,
                &grants,
                &binding.ids,
                window,
                source,
                limits,
            ),
            RestartCandidates::SamplesOnly => {
                self.index.query_batch_samples_only_with_receipts::<C, S>(
                    &checked,
                    &grants,
                    &binding.ids,
                    window,
                    source,
                    limits,
                    None,
                )
            }
        };
        checked.check()?;
        let result = result?;
        let directory = self
            .directory
            .upgrade()
            .ok_or(ColdPodError::StaleSnapshot)?;
        if result.window.series.len() != binding.ids.len() {
            return Err(ContractError::CorruptFormat("incomplete Pod metric batch").into());
        }
        let mut metrics = Vec::with_capacity(binding.ids.len());
        for ((&id, &metric), series) in binding
            .ids
            .iter()
            .zip(self.request.metrics)
            .zip(result.window.series)
        {
            if series.series_id != id {
                return Err(ContractError::CorruptFormat("wrong Pod metric series").into());
            }
            for sample in &series.samples {
                let ts = sample.timestamp_ms;
                if sample.series_id != id
                    || !sample.origin.is_visible_at(window.watermark)
                    || !directory.covers_series_origin(window.scope_id, id, sample.origin)
                    || !(window.range.min_ts..=window.range.max_ts).contains(&ts)
                    || self.bitmap.placement_at(id, ts) != Some(binding.placement)
                {
                    return Err(ContractError::CorruptFormat("unbound Pod metric sample").into());
                }
            }
            metrics.push(ColdPodMetricSamples {
                metric,
                series_id: id,
                samples: series.samples,
            });
        }
        self.check_snapshot(pool, std::slice::from_ref(binding))?;
        let output = ColdPodMetrics {
            owner: self.request.owner,
            pod_uid: self.request.pod_uid,
            covered_l1: window,
            metrics,
            access: result.window.access,
            work: result.work,
            recovery: result.recovery,
            query: result.query,
        };
        Ok((output, result.window.candidates))
    }
}

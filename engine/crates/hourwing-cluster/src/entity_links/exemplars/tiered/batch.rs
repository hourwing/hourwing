// SPDX-License-Identifier: Apache-2.0
//! Registered exemplar series for one Pod at one pool's committed cut.
//! No implicit series expansion, cross-placement stitching or trace lookup.

pub mod combined;

use super::super::label;
use super::{
    consistent_uids, read_error, AuthorizedPool, ColdL1Scope, ColdWindowSource, DirectoryObjects,
    ExemplarBudget, ExemplarGrant, ExemplarLink, ExemplarLinks, ExemplarPlan, L1Window, LinkError,
    PartObjects, Result, TieredExemplarBudget,
};
use crate::entity_links::DataLinkBinding;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{Entity, EntityBitmap, EntityScope, PodPlacement};
use hourwing_tablet_contract::{Clock, ReplicaSeriesDirectory, SeriesId, TimeRange, TimedSample};
use hourwing_tablet_store::store_pool::cold_index::window::{
    batch::{ColdBatchLimits, ColdBatchSeries, MAX_BATCH_SERIES},
    entity::ColdPodRequest,
    ColdWindowAccess,
};
use hourwing_tablet_store::{PersistentTabletPool, SharedPoolLock};
use std::cell::Cell;
use std::collections::{btree_map::Entry, BTreeMap};
use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

type Source = (SeriesId, DataLinkBinding, Range<usize>);

/// The plan stores all witnesses in request order. Keep its vector and the
/// corresponding ranges together, including ranges with no eligible pairs.
#[derive(Debug, Eq, PartialEq)]
pub struct TieredExemplarBatch<'g> {
    pub owner: EntityScope<'g>,
    pub pod_uid: &'g str,
    pub window: TimeRange,
    plan: ExemplarPlan<'g>,
    sources: Vec<Source>,
}

impl<'g> TieredExemplarBatch<'g> {
    pub fn plan(&self) -> &ExemplarPlan<'g> {
        &self.plan
    }

    /// One entry per authorized series, ordered by request, then by original
    /// time within each entry. The same trace/span can have several witnesses.
    pub fn sources(
        &self,
    ) -> impl ExactSizeIterator<Item = (SeriesId, DataLinkBinding, &[ExemplarLink<'g>])> {
        self.sources
            .iter()
            .map(move |(id, binding, range)| (*id, *binding, &self.plan.links[range.clone()]))
    }

    fn reserve(
        grant: ExemplarGrant<'g>,
        window: L1Window,
        count: usize,
        budget: ExemplarBudget,
        with_samples: bool,
    ) -> Result<(Self, usize)> {
        // The native payload budget covers series and sample buffers. The
        // link budget includes the full result header in either mode.
        let header = if with_samples {
            size_of::<combined::TieredCombinedBatch<'_>>()
        } else {
            size_of::<Self>()
        };
        let fixed = header
            + grant.owner.namespace.len()
            + grant.owner.cluster.map_or(0, str::len)
            + grant.pod_uid.len();
        let bytes = budget
            .max_output_bytes
            .min(ExemplarBudget::MAX.max_output_bytes)
            .checked_sub(fixed)
            .filter(|&left| count <= left / size_of::<Source>())
            .ok_or(LinkError::Budget)?;
        let mut sources = Vec::new();
        sources
            .try_reserve_exact(count)
            .map_err(|_| LinkError::Budget)?;
        let bytes = bytes
            .checked_sub(sources.capacity() * size_of::<Source>())
            .ok_or(LinkError::Budget)?;
        let capacity = budget
            .max_links
            .min(ExemplarBudget::MAX.max_links)
            .min(bytes / TieredExemplarBudget::link_bytes(grant));
        let batch = Self {
            owner: grant.owner,
            pod_uid: grant.pod_uid,
            window: window.range,
            plan: ExemplarPlan {
                tablet: grant.tablet,
                watermark: window.watermark,
                links: Vec::new(),
            },
            sources,
        };
        Ok((batch, capacity))
    }
}

struct Selection<'a> {
    bitmaps: BTreeMap<Entity<&'a str>, EntityBitmap<'a>>,
    placement: PodPlacement<'a>,
}

impl ExemplarLinks<'_> {
    fn trace_target(&self) -> Result<u32> {
        match self.binding {
            DataLinkBinding::Traces {
                source_id,
                error_only: false,
                ..
            } => Ok(source_id),
            _ => Err(LinkError::Unbound),
        }
    }

    // Match the single-series selector. Only an endpoint-only definition
    // can use the instance posting, and it must prove the same UID and path.
    fn anchor<'a>(&'a self, uid: &'a str) -> Result<Entity<&'a str>> {
        if label(self.series, "pod").is_some() {
            Ok(Entity::Pod(uid))
        } else {
            Ok(Entity::Instance(
                label(self.series, "instance").ok_or(LinkError::Unknown)?,
            ))
        }
    }

    fn select_batch<'a>(
        requests: &[(&'a Self, ExemplarGrant<'a>)],
        directory: &Arc<ReplicaSeriesDirectory>,
        window: L1Window,
        check: impl Fn() -> Result<()>,
    ) -> Result<Selection<'a>> {
        let mut bitmaps = BTreeMap::new();
        let mut remaining = 1 << 20;
        let mut placement = None;
        for &(bound, grant) in requests {
            check()?;
            let id = grant.series_id;
            if !directory.matches_metric_visible(
                id,
                window.scope_id,
                window.watermark,
                bound.metric,
            ) || directory.get(id).as_ref() != Some(bound.series)
            {
                return Err(LinkError::Unknown);
            }
            // One bounded posting per anchor. All subsequent probes use the
            // exact registered ID directly, without materializing ID lists.
            let entity = bound.anchor(grant.pod_uid)?;
            let bitmap = match bitmaps.entry(entity) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let bitmap = bound.history.build_bitmap(
                        directory,
                        window.scope_id,
                        window.watermark,
                        window.range,
                        entity,
                        remaining,
                    )?;
                    remaining = remaining
                        .checked_sub(bitmap.read_bytes())
                        .ok_or(LinkError::Budget)?;
                    entry.insert(bitmap)
                }
            };
            check()?;
            let path = bitmap
                .placement_at(id, window.range.min_ts)
                .ok_or(LinkError::Unknown)?;
            if !bitmap.windows(id).eq(std::iter::once(window.range))
                || bitmap.placement_at(id, window.range.max_ts) != Some(path)
                || path.owner != grant.owner
                || path.pod_uid != grant.pod_uid
                || !consistent_uids(bound.series, path)
                || placement.is_some_and(|prior| prior != path)
            {
                return Err(LinkError::Unknown);
            }
            placement = Some(path);
        }
        Ok(Selection {
            bitmaps,
            placement: placement.ok_or(LinkError::Unknown)?,
        })
    }

    /// The host supplies one independent registration and policy grant per
    /// distinct ID (1 to 16), all on the same authenticated route, history,
    /// exact UID and trace target. Binding limits can differ. The requested
    /// interval must fit one confirmed placement and the current committed cut.
    ///
    /// Use the separate empty projection and zero-cache tier of
    /// [Self::read_tiered]. Share one 1 MiB selection allowance, deadline,
    /// index, native scan and output budget. A late or incomplete read, even
    /// of the final empty source, invalidates the entire result.
    pub fn read_tiered_batch<'g, C: Clock>(
        requests: &[(&Self, ExemplarGrant<'g>)],
        pool: &impl SharedPoolLock<RealFs, C>,
        window: L1Window,
        source: ColdWindowSource<'_, DirectoryObjects>,
        budget: TieredExemplarBudget,
    ) -> Result<TieredExemplarBatch<'g>> {
        Self::read_batch(requests, None, pool, window, source, budget).map(|(batch, ..)| batch)
    }

    fn read_batch<'g, C: Clock, S: PartObjects>(
        requests: &[(&Self, ExemplarGrant<'g>)],
        sample_policy: Option<&BTreeMap<SeriesId, ColdPodRequest<'_>>>,
        pool: &impl SharedPoolLock<RealFs, C>,
        window: L1Window,
        source: ColdWindowSource<'_, S>,
        mut budget: TieredExemplarBudget,
    ) -> Result<(
        TieredExemplarBatch<'g>,
        Vec<ColdBatchSeries>,
        ColdWindowAccess,
    )> {
        let &(first, auth) = requests.first().ok_or(LinkError::InvalidInput)?;
        if requests.len() > MAX_BATCH_SERIES {
            return Err(LinkError::Budget);
        }
        let (_, check) = first.start_tiered(auth, window, &source, &mut budget)?;
        let target = first.trace_target()?;
        let mut ids = Vec::with_capacity(requests.len());
        let mut grants = BTreeMap::new();
        for &(bound, grant) in requests {
            check()?;
            bound.validate_grant(grant, window)?;
            if grant.owner != auth.owner
                || grant.pod_uid != auth.pod_uid
                || !std::ptr::eq(bound.history, first.history)
            {
                return Err(LinkError::Forbidden);
            }
            if bound.trace_target()? != target {
                return Err(LinkError::Unbound);
            }
            let policy = L1Window {
                tablet_id: grant.tablet,
                scope_id: grant.owner.scope,
                range: grant.window,
                watermark: window.watermark,
            };
            if grants.insert(grant.series_id, policy).is_some() {
                return Err(LinkError::InvalidInput);
            }
            ids.push(grant.series_id);
        }
        let sample_grants = sample_policy
            .map(|policy| combined::authorize(requests, policy, window))
            .transpose()?;
        let (mut batch, capacity) = TieredExemplarBatch::reserve(
            auth,
            window,
            requests.len(),
            budget.links,
            sample_grants.is_some(),
        )?;
        let (before, directory) = {
            let guard = pool.lock_exclusive();
            check()?;
            if guard.root() == source.local_root {
                return Err(LinkError::InvalidInput);
            }
            first.snapshot(&guard, window)?
        };
        let selected = Self::select_batch(requests, &directory, window, check)?;
        drop(directory);

        let recheck = |live: &PersistentTabletPool<RealFs, C>| {
            check()?;
            let (current, _) = first.snapshot(live, window)?;
            if !before.unchanged(&current) || live.is_poisoned() {
                return Err(LinkError::Unavailable);
            }
            check()
        };
        let guard = pool.lock_exclusive();
        recheck(&guard)?;
        let index = guard
            .build_cold_window_index(
                ColdL1Scope {
                    tablet_id: window.tablet_id,
                    scope_id: window.scope_id,
                    watermark: window.watermark,
                },
                budget.index,
            )
            .map_err(|e| read_error(e.into()))?;
        check()?;
        let authorized = AuthorizedPool::<C, _> {
            pool,
            first: Cell::new(Some(guard)),
        };
        let limits = ColdBatchLimits {
            max_series: ids.len(),
            query: budget.query,
            window: budget.limits,
        };
        let verify = |cut, count, l1: ColdWindowAccess| {
            check()?;
            if cut != window.watermark
                || count != requests.len()
                || l1.archive_bindings != l1.touched_parts
                || l1.archived_parts != l1.touched_parts
                || l1.local_parts != 0
            {
                return Err(LinkError::Unavailable);
            }
            Ok(())
        };
        let mut record =
            |(bound, grant): (&Self, ExemplarGrant<'g>), id, points, samples: &[TimedSample]| {
                check()?;
                if id != grant.series_id {
                    return Err(LinkError::Unavailable);
                }
                let bitmap = selected
                    .bitmaps
                    .get(&bound.anchor(grant.pod_uid)?)
                    .ok_or(LinkError::Unavailable)?;
                let confirmed = |id, ts| {
                    check()?;
                    Ok(bitmap.placement_at(id, ts) == Some(selected.placement))
                };
                bound.check_samples(samples, window, confirmed)?;
                let start = batch.plan.links.len();
                // record compares (series, timestamp), so adjacent equal pairs
                // from different metrics never consume one another's witness.
                bound.record_tiered(
                    grant,
                    window,
                    points,
                    &mut batch.plan,
                    capacity.min(start + bound.limit),
                    |row| confirmed(row.series_id, row.timestamp_ms),
                )?;
                batch
                    .sources
                    .push((id, bound.binding, start..batch.plan.links.len()));
                Ok(())
            };
        let (series, l1) = if let Some(samples) = sample_grants {
            let mut rows = index
                .query_tiered_batch_combined(
                    &authorized,
                    &samples,
                    &grants,
                    &ids,
                    window,
                    source,
                    limits,
                )
                .map_err(read_error)?;
            verify(rows.watermark, rows.series.len(), rows.l1)?;
            for (&request, item) in requests.iter().zip(&mut rows.series) {
                record(
                    request,
                    item.series_id,
                    std::mem::take(&mut item.exemplars),
                    &item.samples,
                )?;
            }
            (rows.series, rows.l1)
        } else {
            let rows = index
                .query_tiered_exemplars_batch(&authorized, &grants, &ids, window, source, limits)
                .map_err(read_error)?;
            verify(rows.watermark, rows.series.len(), rows.l1)?;
            for (&request, item) in requests.iter().zip(rows.series) {
                record(request, item.series_id, item.exemplars, &[])?;
            }
            (Vec::new(), rows.l1)
        };
        drop(selected);
        let guard = pool.lock_exclusive();
        recheck(&guard)?;
        Ok((batch, series, l1))
    }
}

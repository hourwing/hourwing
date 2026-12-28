// SPDX-License-Identifier: Apache-2.0
//! One committed Pod history across staging, L0 and archived L1. The bitmap
//! supplies the only allowed (series, window) pairs. A path change is a
//! boundary even if its series ID and both endpoint aliases stay the same.

use super::{CheckedPool, Grant, Stamp, TieredPodSamples, TieredSeriesSamples};
use crate::l1_part::{
    cold::PartObjects,
    tiered_read::{L1Window, WindowLimits},
};
use crate::store_pool::cold_index::{
    window::{
        entity::{
            segments::{ColdPodSegmentBudget, ColdPodSegmentError as Error},
            ColdPodError, ColdPodRequest,
        },
        ColdWindowError, ColdWindowSource,
    },
    ColdIndexError, ColdL1Index, ColdQueryBudget,
};
use crate::SharedPoolLock;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityBitmap, EntityError, EntityHistory, EntityQuery,
};
use hourwing_tablet_contract::{Clock, ContractError, ReplicaSeriesDirectory, SeriesId, TimeRange};
use std::cell::Cell;
use std::mem::size_of;

type Result<T> = std::result::Result<T, Error>;

/// Disjoint grants in time order, including grants with no visible samples.
/// The outer request preserves the full window. Each inner request covers
/// only its own placement and carries the same exact committed cut.
#[derive(Debug)]
pub struct TieredPodSegments<'a> {
    pub request: ColdPodRequest<'a>,
    pub manifest_seq: u64,
    pub directory_reset_gen: u64,
    pub segments: Vec<TieredPodSamples<'a>>,
}

impl<'a> TieredPodSegments<'a> {
    /// Missing binding evidence, including interior gaps and single instants.
    pub fn unconfirmed_ranges(&self) -> impl Iterator<Item = TimeRange> + use<'a, '_> {
        let window = self.request.window.range;
        let mut next = Some(window.min_ts);
        self.segments
            .iter()
            .map(|s| Some(s.covered))
            .chain(std::iter::once(None))
            .filter_map(move |range| {
                let start = next?;
                if let Some(range) = range {
                    next = range.max_ts.checked_add(1);
                    TimeRange::half_open(start, range.min_ts).ok()
                } else {
                    TimeRange::inclusive(start, window.max_ts).ok()
                }
            })
    }
}

impl ColdL1Index {
    /// Opt in with this tablet's sample index at the requested cut and an
    /// authoritative history. Resolve all paths once, then return all or error.
    /// An exact metric may switch physical IDs only across disjoint intervals.
    /// A missing binding for the entire request is `UnknownBinding`.
    ///
    /// The build allowance covers the supplied index, the pool pin, the
    /// bitmap and segment metadata. Rows, payload and series quota are split
    /// evenly across actual grants. Reserve one encoded part ceiling for each
    /// L0 or L1 scan, including repeats. Admission reserves all pooled L0 files
    /// before each read, so unrelated files or skew can cause rejection.
    /// Every selected L1 file needs a verified receipt, including local hits.
    /// An in-flight synchronous read may finish after the absolute deadline,
    /// in which case the entire result is discarded.
    pub fn query_tiered_pod_segments<'a, C: Clock, S: PartObjects>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        history: &'a EntityHistory,
        request: ColdPodRequest<'a>,
        source: ColdWindowSource<'_, S>,
        budget: ColdPodSegmentBudget,
        clock: &dyn Clock,
    ) -> Result<TieredPodSegments<'a>> {
        let check_time = || {
            if clock.now() >= budget.deadline {
                Err(Error::DeadlineExceeded)
            } else {
                Ok(())
            }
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
            let parts = l0.saturating_add(l1);
            let staged = guard.maintenance_backlog().0;
            if self.bytes() > budget.build.index.max_index_bytes
                || parts > budget.build.index.max_catalog_parts as u64
                || staged > budget.build.max_staging_rows
            {
                return Err(ColdPodError::Cold(ColdIndexError::BuildBudget.into()).into());
            }
            if parts > budget.window.max_parts as u64 || staged > budget.window.max_selected_rows {
                return Err(query_budget());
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
            max_bytes: budget.build.max_entity_bytes,
        };
        let bitmap = view.entity_bitmap(history, query.entity, query.max_bytes)?;
        drop(view);
        check_time()?;
        let ids = bitmap.select_ids(
            &directory,
            window.scope_id,
            window.watermark,
            window.range,
            query,
        )?;
        let count = ids.iter().try_fold(0usize, |total, &id| {
            check_time()?;
            total
                .checked_add(bitmap.windows(id).count())
                .filter(|&n| n <= budget.max_segments)
                .ok_or(Error::SegmentLimit)
        })?;
        if count == 0 {
            return Err(ColdPodError::UnknownBinding.into());
        }
        // Bound allocation by actual postings, never by the caller's limits.
        let mut bytes = query
            .max_bytes
            .checked_sub(bitmap.retained_bytes())
            .and_then(|n| n.checked_sub(ids.capacity() * size_of::<SeriesId>()))
            .ok_or(EntityError::Budget)?;
        let mut grants = reserve(count, &mut bytes)?;
        for id in ids {
            for range in bitmap.windows(id) {
                check_time()?;
                grants.push(bind(&bitmap, &directory, request, id, range)?);
            }
        }
        grants.sort_unstable_by_key(|g| g.range.min_ts);
        if grants
            .windows(2)
            .any(|w| w[0].range.max_ts >= w[1].range.min_ts)
        {
            return Err(ColdPodError::MultipleSeries.into());
        }

        let mut segments = reserve(count, &mut bytes)?;
        let mut remaining = Remaining::new(budget, count);
        let mut previous = None;
        for grant in grants {
            check_time()?;
            let clipped = L1Window {
                range: grant.range,
                ..window
            };
            // Pass this exact lock to the inner pin. It is released by the
            // tiered reader before opening any local file or archive object.
            let guard = pool.lock_exclusive();
            stamp.revalidate::<C>(&guard, &directory, clipped)?;
            let (query, limits) = remaining.admit(guard.part_and_retry_counts().0)?;
            check_time()?;
            let series = self
                .query_tiered_samples(
                    &CheckedPool::<C, _> {
                        pool,
                        first: Cell::new(Some(guard)),
                    },
                    grant.id,
                    clipped,
                    ColdWindowSource {
                        local_root: source.local_root,
                        tier: source.tier,
                        receipts: source.receipts,
                    },
                    query,
                    limits,
                )
                .map_err(ColdPodError::from)?;
            check_time()?;
            if series.l1.archive_bindings != series.l1.touched_parts {
                return Err(ColdPodError::MissingReceipt.into());
            }
            if series.watermark != window.watermark || series.series_id != grant.id {
                return Err(ColdPodError::StaleSnapshot.into());
            }
            remaining.charge(&series)?;
            for sample in &series.samples {
                check_time()?;
                let ts = sample.timestamp_ms;
                if sample.series_id != grant.id
                    || !sample.origin.is_visible_at(window.watermark)
                    || !(grant.range.min_ts..=grant.range.max_ts).contains(&ts)
                    || bitmap.placement_at(grant.id, ts) != Some(grant.placement)
                    || previous.is_some_and(|last| last >= ts)
                {
                    return Err(ContractError::CorruptFormat("invalid tiered Pod sequence").into());
                }
                previous = Some(ts);
            }
            segments.push(TieredPodSamples {
                request: ColdPodRequest {
                    window: clipped,
                    ..request
                },
                covered: grant.range,
                placement: grant.placement,
                series,
            });
        }

        // Recheck every covered interval under one lock, including empty
        // grants. Coverage outside the authorization says nothing about it.
        let guard = pool.lock_exclusive();
        for segment in &segments {
            stamp.revalidate::<C>(&guard, &directory, segment.request.window)?;
        }
        check_time()?;
        Ok(TieredPodSegments {
            request,
            manifest_seq: stamp.manifest,
            directory_reset_gen: stamp.generation,
            segments,
        })
    }
}

fn reserve<T>(count: usize, bytes: &mut usize) -> Result<Vec<T>> {
    let mut values = Vec::<T>::new();
    let needed = count
        .checked_mul(size_of::<T>())
        .ok_or(EntityError::Budget)?;
    if needed > *bytes || values.try_reserve_exact(count).is_err() {
        return Err(EntityError::Budget.into());
    }
    *bytes = bytes
        .checked_sub(values.capacity() * size_of::<T>())
        .ok_or(EntityError::Budget)?;
    Ok(values)
}

fn bind<'a>(
    bitmap: &EntityBitmap<'a>,
    directory: &ReplicaSeriesDirectory,
    request: ColdPodRequest<'a>,
    id: SeriesId,
    range: TimeRange,
) -> Result<Grant<'a>> {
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
    if validity.intersect(request.window.range) != Some(range)
        || bitmap.placement_at(id, range.max_ts) != Some(placement)
    {
        return Err(EntityError::AmbiguousHistory.into());
    }
    // As in the single-grant reader, verify upstream UID labels against
    // this specific path in addition to the bitmap's Pod and alias checks.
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
    Ok(Grant {
        id,
        range,
        placement,
    })
}

fn query_budget() -> Error {
    ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::QueryBudget)).into()
}

struct Remaining {
    query: ColdQueryBudget,
    limits: WindowLimits,
    scans: usize,
    backfills: usize,
    samples: usize,
}

impl Remaining {
    fn new(budget: ColdPodSegmentBudget, count: usize) -> Self {
        let mut limits = budget.window;
        // These costs precede filtering and deduplication. The inner API
        // cannot report exact usage, so never reuse an unused share.
        limits.max_selected_rows /= count as u64;
        limits.max_payload_bytes /= count;
        limits.max_series_quota /= count;
        let scans = budget
            .max_scan_bytes
            .checked_div(limits.max_part_bytes)
            .unwrap_or(0);
        Self {
            query: budget.query,
            limits,
            scans: scans.min(limits.max_parts),
            backfills: budget.max_backfill_parts,
            samples: budget.max_samples,
        }
    }

    fn admit(&self, pooled_l0: u64) -> Result<(ColdQueryBudget, WindowLimits)> {
        // max_parts must still admit the entire pool for the inner pin.
        // Bound L1 via the planner after conservatively reserving L0.
        let mut query = self.query;
        let mut limits = self.limits;
        let l0 = usize::try_from(pooled_l0).map_err(|_| query_budget())?;
        let available = self.scans.checked_sub(l0).ok_or_else(query_budget)?;
        query.max_candidates = query.max_candidates.min(available);
        if self.backfills == 0 {
            limits.max_backfill_bytes = 0;
        } else if limits.max_backfill_bytes != 0 {
            // Any local projection can disappear before the reader plans.
            query.max_candidates = query.max_candidates.min(self.backfills);
        }
        Ok((query, limits))
    }

    fn charge(&mut self, series: &TieredSeriesSamples) -> Result<()> {
        self.samples = self
            .samples
            .checked_sub(series.samples.len())
            .ok_or(Error::SampleLimit)?;
        let l1 = series.l1;
        let scans = series
            .l0_parts
            .checked_add(l1.touched_parts)
            .ok_or_else(query_budget)?;
        for (left, used) in [
            (&mut self.query.max_examined_parts, l1.examined_parts),
            (&mut self.query.max_index_blocks, l1.index_blocks),
            (&mut self.query.max_candidates, l1.touched_parts),
            (&mut self.scans, scans),
            (&mut self.backfills, l1.archived_parts),
            (&mut self.limits.max_backfill_bytes, l1.backfill_bytes),
        ] {
            *left = left.checked_sub(used).ok_or_else(query_budget)?;
        }
        Ok(())
    }
}

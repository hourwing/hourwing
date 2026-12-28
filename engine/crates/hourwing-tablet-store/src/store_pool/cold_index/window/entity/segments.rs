// SPDX-License-Identifier: Apache-2.0
//! Opt-in history of a single Pod UID and exact metric on one sealed L1+ route.
//! Derive every grant from one committed pin. Keep changes of path separate
//! even at adjacent milliseconds. Never fill missing history from an address.

use super::{current_directory, ColdPodBudget, ColdPodError, ColdPodRequest, ColdPodSamples};
use crate::l1_part::{cold::PartObjects, tiered_read::WindowLimits};
use crate::store_pool::cold_index::{
    window::{ColdWindowAccess, ColdWindowError, ColdWindowIndex, ColdWindowSource},
    ColdIndexError, ColdL1Scope, ColdQueryBudget,
};
use crate::SharedPoolLock;
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityBitmap, EntityError, EntityHistory, EntityQuery,
};
use hourwing_tablet_contract::{
    Clock, ContractError, MonoInstant, ReplicaSeriesDirectory, SeriesId, TimeRange,
};
use std::mem::size_of;
use std::sync::{Arc, Weak};

/// One allowance for preparation and the entire read, including repeated
/// probes and reads of a part spanning multiple ownership intervals.
/// Candidates, selected rows, payload and series quota are divided evenly
/// across actual grants. Skew can cause conservative rejection.
#[derive(Clone, Copy, Debug)]
pub struct ColdPodSegmentBudget {
    pub build: ColdPodBudget,
    pub query: ColdQueryBudget,
    pub window: WindowLimits,
    pub max_segments: usize,
    /// Encoded scan reservation. Charge the per-part ceiling for each
    /// selected part, including local hits. Backfill bytes are metered separately.
    pub max_scan_bytes: usize,
    /// Includes cache hits, just like WindowLimits::max_backfill_bytes.
    /// A nonzero allowance reserves room for every possible projection miss.
    pub max_backfill_parts: usize,
    pub max_samples: usize,
    /// Absolute instant on the supplied monotonic clock. A synchronous
    /// window already in flight cannot be interrupted. Discard it on expiry.
    pub deadline: MonoInstant,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ColdPodSegmentError {
    Pod(ColdPodError),
    SegmentLimit,
    SampleLimit,
    DeadlineExceeded,
}

impl From<ColdPodError> for ColdPodSegmentError {
    fn from(error: ColdPodError) -> Self {
        Self::Pod(error)
    }
}

impl From<EntityError> for ColdPodSegmentError {
    fn from(error: EntityError) -> Self {
        Self::Pod(error.into())
    }
}

impl From<ContractError> for ColdPodSegmentError {
    fn from(error: ContractError) -> Self {
        Self::Pod(error.into())
    }
}

type Result<T> = std::result::Result<T, ColdPodSegmentError>;

/// A segment's request is its exact clipped grant. The outer request
/// retains the original bounds. An empty segment still has path evidence.
/// No claim about staging, L0, exemplars or any other tablet.
#[derive(Debug)]
pub struct ColdPodSegments<'a> {
    pub request: ColdPodRequest<'a>,
    pub manifest_seq: u64,
    pub directory_reset_gen: u64,
    pub segments: Vec<ColdPodSamples<'a>>,
}

impl<'a> ColdPodSegments<'a> {
    /// Prefix, interior holes and suffix in time order. Do not infer zeroes
    /// or bridge a gap just because the same physical series resumes later.
    pub fn unconfirmed_ranges(&self) -> impl Iterator<Item = TimeRange> + use<'a, '_> {
        let requested = self.request.window.range;
        let mut start = Some(requested.min_ts);
        self.segments
            .iter()
            .map(|s| Some(s.covered_l1))
            .chain(std::iter::once(None))
            .filter_map(move |covered| {
                let from = start?;
                if let Some(range) = covered {
                    start = range.max_ts.checked_add(1);
                    TimeRange::half_open(from, range.min_ts).ok()
                } else {
                    TimeRange::inclusive(from, requested.max_ts).ok()
                }
            })
    }
}

/// A single-use plan. Neither series IDs nor subwindows can be supplied by
/// the caller. No part handles or strong directory references survive prepare.
pub struct ColdPodSegmentRead<'a> {
    index: ColdWindowIndex,
    directory: Weak<ReplicaSeriesDirectory>,
    bitmap: EntityBitmap<'a>,
    clock: &'a dyn Clock,
    budget: ColdPodSegmentBudget,
    output: ColdPodSegments<'a>,
}

impl<'a> ColdPodSegmentRead<'a> {
    pub fn prepare<C: Clock>(
        pool: &impl SharedPoolLock<RealFs, C>,
        clock: &'a dyn Clock,
        history: &'a EntityHistory,
        request: ColdPodRequest<'a>,
        budget: ColdPodSegmentBudget,
    ) -> Result<Self> {
        budget.check_time(clock)?;
        let window = request.window;
        if request.owner.scope != window.scope_id {
            return Err(EntityError::ScopeMismatch.into());
        }
        if request.pod_uid.is_empty() || request.metric.is_empty() {
            return Err(EntityError::InvalidInput.into());
        }
        TimeRange::inclusive(window.range.min_ts, window.range.max_ts)?;
        let (index, directory, view, manifest_seq, directory_reset_gen) = {
            let guard = pool.lock_exclusive();
            let directory = current_directory::<C>(&guard, window)?;
            let (l0, l1, ..) = guard.part_and_retry_counts();
            if l0.saturating_add(l1) > budget.build.index.max_catalog_parts as u64
                || guard.maintenance_backlog().0 > budget.build.max_staging_rows
            {
                return Err(ColdPodError::Cold(ColdWindowError::Index(
                    ColdIndexError::BuildBudget,
                ))
                .into());
            }
            let scope = ColdL1Scope {
                tablet_id: window.tablet_id,
                scope_id: window.scope_id,
                watermark: window.watermark,
            };
            let index = guard
                .build_cold_window_index(scope, budget.build.index)
                .map_err(|e| ColdPodError::Cold(e.into()))?;
            let view = guard.open_selected_read_view(
                window.tablet_id,
                window.scope_id,
                window.watermark,
                &[window.range],
            )?;
            (
                index,
                directory,
                view,
                guard.manifest_seq(),
                guard.tablet_directory_reset_gen(window.tablet_id)?,
            )
        };
        budget.check_time(clock)?;
        let query = EntityQuery {
            entity: Entity::Pod(request.pod_uid),
            metric: request.metric,
            labels: &[],
            max_bytes: budget.build.max_entity_bytes,
        };
        let bitmap = view.entity_bitmap(history, query.entity, query.max_bytes)?;
        drop(view);
        budget.check_time(clock)?;
        let ids = bitmap.select_ids(
            &directory,
            window.scope_id,
            window.watermark,
            window.range,
            query,
        )?;
        let count = ids.iter().try_fold(0usize, |n, &id| {
            n.checked_add(bitmap.windows(id).count())
                .filter(|&next| next <= budget.max_segments)
                .ok_or(ColdPodSegmentError::SegmentLimit)
        })?;
        if count == 0 {
            return Err(ColdPodError::UnknownBinding.into());
        }
        // During planning the bitmap, selected IDs and all segment evidence
        // coexist. Allocate for observed hits only, never the caller's cap.
        let capacity = query
            .max_bytes
            .checked_sub(bitmap.retained_bytes())
            .and_then(|left| left.checked_sub(ids.capacity() * size_of::<SeriesId>()))
            .ok_or(EntityError::Budget)?
            / size_of::<ColdPodSamples<'_>>();
        let mut segments = Vec::new();
        if count > capacity
            || segments.try_reserve_exact(count).is_err()
            || segments.capacity() > capacity
        {
            return Err(EntityError::Budget.into());
        }
        for id in ids {
            for range in bitmap.windows(id) {
                budget.check_time(clock)?;
                segments.push(bind(&bitmap, &directory, request, id, range)?);
            }
        }
        segments.sort_unstable_by_key(|s| s.covered_l1.min_ts);
        // A switch of physical series is safe only across disjoint grants.
        if segments
            .windows(2)
            .any(|pair| pair[0].covered_l1.max_ts >= pair[1].covered_l1.min_ts)
        {
            return Err(ColdPodError::MultipleSeries.into());
        }
        budget.check_time(clock)?;
        Ok(Self {
            index,
            directory: Arc::downgrade(&directory),
            bitmap,
            clock,
            budget,
            output: ColdPodSegments {
                request,
                manifest_seq,
                directory_reset_gen,
                segments,
            },
        })
    }

    fn check_snapshot<C: Clock>(&self, pool: &impl SharedPoolLock<RealFs, C>) -> Result<()> {
        let window = self.output.request.window;
        let guard = pool.lock_exclusive();
        let live = current_directory::<C>(&guard, window)?;
        if !self.directory.ptr_eq(&Arc::downgrade(&live))
            || guard.manifest_seq() != self.output.manifest_seq
            || guard.tablet_directory_reset_gen(window.tablet_id)?
                != self.output.directory_reset_gen
        {
            return Err(ColdPodError::StaleSnapshot.into());
        }
        Ok(())
    }

    /// Publish all segments together. The indexed reader checks the exact
    /// catalog and coverage on each query and releases the lock before I/O.
    pub fn read<C: Clock, S: PartObjects>(
        mut self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ColdWindowSource<'_, S>,
    ) -> Result<ColdPodSegments<'a>> {
        let count = self.output.segments.len();
        let mut left = self.budget;
        // The reader only reports the final catalog and selected series.
        // Reserve equal shares for hidden planner candidates and pre-filter
        // consumption. A skewed request can therefore fail conservatively.
        left.query.max_candidates /= count;
        left.window.max_selected_rows /= count as u64;
        left.window.max_payload_bytes /= count;
        left.window.max_series_quota /= count;
        for i in 0..count {
            left.check_time(self.clock)?;
            self.check_snapshot(pool)?;
            left.check_time(self.clock)?;
            let segment = &mut self.output.segments[i];
            let limits = left.limits();
            let result = self
                .index
                .query_series(
                    pool,
                    segment.series_id,
                    segment.request.window,
                    ColdWindowSource {
                        local_root: source.local_root,
                        tier: source.tier,
                        receipts: source.receipts,
                    },
                    left.query,
                    limits,
                )
                .map_err(ColdPodError::from)?;
            left.check_time(self.clock)?;
            if result.access.archive_bindings != result.access.touched_parts {
                return Err(ColdPodError::MissingReceipt.into());
            }
            left.charge(result.access, limits.max_part_bytes, result.samples.len())?;
            for sample in &result.samples {
                left.check_time(self.clock)?;
                let ts = sample.timestamp_ms;
                if sample.series_id != segment.series_id
                    || !sample
                        .origin
                        .is_visible_at(segment.request.window.watermark)
                    || !(segment.covered_l1.min_ts..=segment.covered_l1.max_ts).contains(&ts)
                    || self.bitmap.placement_at(sample.series_id, ts) != Some(segment.placement)
                {
                    return Err(ContractError::CorruptFormat("unbound Pod segment sample").into());
                }
            }
            segment.samples = result.samples;
            segment.access = result.access;
        }
        // Also cover a replacement during the last GET, including when the
        // new directory has identical numeric IDs and an unchanged cut.
        self.check_snapshot(pool)?;
        left.check_time(self.clock)?;
        Ok(self.output)
    }
}

fn bind<'a>(
    bitmap: &EntityBitmap<'a>,
    directory: &ReplicaSeriesDirectory,
    mut request: ColdPodRequest<'a>,
    series_id: SeriesId,
    range: TimeRange,
) -> Result<ColdPodSamples<'a>> {
    let placement = bitmap
        .placement_at(series_id, range.min_ts)
        .ok_or(ColdPodError::UnknownBinding)?;
    if placement.owner != request.owner || placement.pod_uid != request.pod_uid {
        return Err(EntityError::ScopeMismatch.into());
    }
    let full = match placement.until_ms {
        Some(end) => TimeRange::half_open(placement.from_ms, end)?,
        None => TimeRange::inclusive(placement.from_ms, i64::MAX)?,
    };
    if full.intersect(request.window.range) != Some(range)
        || bitmap.placement_at(series_id, range.max_ts) != Some(placement)
    {
        return Err(EntityError::AmbiguousHistory.into());
    }
    // The bitmap verifies cluster, namespace, Pod name, instance and both
    // spellings of the Pod UID. Check every explicit upstream UID per path.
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
    request.window.range = range;
    Ok(ColdPodSamples {
        request,
        covered_l1: range,
        placement,
        series_id,
        samples: Vec::new(),
        access: ColdWindowAccess::default(),
    })
}

impl ColdPodSegmentBudget {
    fn check_time(&self, clock: &dyn Clock) -> Result<()> {
        if clock.now() >= self.deadline {
            return Err(ColdPodSegmentError::DeadlineExceeded);
        }
        Ok(())
    }

    fn limits(&self) -> WindowLimits {
        let mut limits = self.window;
        limits.max_part_bytes = limits.max_part_bytes.min(self.max_scan_bytes);
        let scans = self
            .max_scan_bytes
            .checked_div(limits.max_part_bytes)
            .unwrap_or(0);
        limits.max_parts = limits.max_parts.min(scans);
        // A projection file may disappear. Reserve for every possible miss
        // before binding. With no backfill left, allow local-only reads.
        if self.max_backfill_parts == 0 {
            limits.max_backfill_bytes = 0;
        } else if limits.max_backfill_bytes != 0 {
            limits.max_parts = limits.max_parts.min(self.max_backfill_parts);
        }
        limits
    }

    fn charge(
        &mut self,
        access: ColdWindowAccess,
        part_bytes: usize,
        samples: usize,
    ) -> Result<()> {
        self.max_samples = self
            .max_samples
            .checked_sub(samples)
            .ok_or(ColdPodSegmentError::SampleLimit)?;
        let exceeded = || ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::QueryBudget));
        let scanned = access
            .touched_parts
            .checked_mul(part_bytes)
            .ok_or_else(exceeded)?;
        for (remaining, used) in [
            (&mut self.query.max_examined_parts, access.examined_parts),
            (&mut self.query.max_index_blocks, access.index_blocks),
            (&mut self.window.max_parts, access.touched_parts),
            (&mut self.max_scan_bytes, scanned),
            (&mut self.max_backfill_parts, access.archived_parts),
            (&mut self.window.max_backfill_bytes, access.backfill_bytes),
        ] {
            *remaining = remaining.checked_sub(used).ok_or_else(exceeded)?;
        }
        Ok(())
    }
}

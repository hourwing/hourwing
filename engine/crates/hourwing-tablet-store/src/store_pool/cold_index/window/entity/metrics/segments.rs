// SPDX-License-Identifier: Apache-2.0
//! Explicit multi-metric reads of disjoint, independently authorized Pod
//! placements. Only a complete batch can leave the plan.

mod estimate;
mod tiered;

pub use estimate::{ColdPodMetricsSegmentsEstimate, ColdPodMetricsTieredEstimate};

use super::{
    BatchReceiptLimits, BatchReceiptWork, ColdPodError, ColdPodMetrics, ColdPodMetricsBudget,
    ColdPodMetricsRead, ColdPodMetricsRequest, ColdPodRequest, ColdWindowAccess, MetricBinding,
    MetricSnapshot, ObjectReads, PartObjects, ReceiptSource, RestartCandidates, SharedPoolLock,
    SnapshotPool, MAX_BATCH_SERIES, METRIC_BYTES,
};
use crate::store_pool::cold_index::{
    window::{
        entity::segments::{
            ColdPodSegmentBudget, ColdPodSegmentError as Error, ColdPodSegmentRead,
        },
        ColdWindowError,
    },
    ColdIndexError,
};
use hourwing_faultfs::RealFs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, PodPlacement,
};
use hourwing_tablet_contract::{Clock, MonoInstant, ReplicaSeriesDirectory, TimeRange};
use std::mem::size_of;
use std::sync::Arc;

type Result<T> = std::result::Result<T, Error>;

/// Divide the build limits between one native validation per name and one
/// common snapshot. Divide the hidden row, payload and active-series quotas
/// evenly between confirmed intervals. Skew can cause a conservative refusal.
#[derive(Clone, Copy, Debug)]
pub struct ColdPodMetricsSegmentBudget {
    /// One budget across all preparations and reads. max_series bounds the
    /// number of names. max_part_bytes is still a per-object ceiling.
    pub metrics: ColdPodMetricsBudget,
    pub max_segments: usize,
    /// Total returned LWW winners across all metrics and intervals.
    pub max_samples: usize,
    /// Absolute time on the supplied clock. Discard an in-flight batch on expiry.
    pub deadline: MonoInstant,
}

#[derive(Debug)]
pub struct ColdPodMetricsSegment<'a> {
    pub placement: PodPlacement<'a>,
    /// The exact clipped grant, in request order, including empty metrics.
    pub batch: ColdPodMetrics<'a>,
}

#[derive(Debug)]
pub struct ColdPodMetricsSegments<'a> {
    pub request: ColdPodMetricsRequest<'a>,
    pub manifest_seq: u64,
    pub directory_reset_gen: u64,
    pub segments: Vec<ColdPodMetricsSegment<'a>>,
    /// Actual uncached GETs. A part spanning two grants counts twice per phase.
    pub recovery: ObjectReads,
    pub query: ObjectReads,
}

impl<'a> ColdPodMetricsSegments<'a> {
    /// Holes in the evidence, including a possible prefix and suffix. An
    /// authorized segment with no sealed samples is never a hole.
    pub fn unconfirmed_ranges(&self) -> impl Iterator<Item = TimeRange> + use<'a, '_> {
        unconfirmed_ranges(
            self.request.window.range,
            self.segments.iter().map(|s| s.batch.covered_l1.range),
        )
    }
}

fn unconfirmed_ranges(
    requested: TimeRange,
    covered: impl Iterator<Item = TimeRange>,
) -> impl Iterator<Item = TimeRange> {
    let mut start = Some(requested.min_ts);
    covered
        .map(Some)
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

/// Single-use plan created by [`ColdPodMetricsRead::prepare_segments`].
pub struct ColdPodMetricsSegmentRead<'a> {
    snapshot: MetricSnapshot<'a>,
    bindings: Vec<MetricBinding<'a>>,
    clock: &'a dyn Clock,
    deadline: MonoInstant,
    limits: BatchReceiptLimits,
    samples_left: usize,
    estimate_bytes: usize,
    output: ColdPodMetricsSegments<'a>,
}

fn check_time(clock: &dyn Clock, deadline: MonoInstant) -> Result<()> {
    if clock.now() >= deadline {
        return Err(Error::DeadlineExceeded);
    }
    Ok(())
}

fn reserve<T>(count: usize, bytes: &mut usize) -> Result<Vec<T>> {
    let mut values = Vec::new();
    if count > *bytes / size_of::<T>() || values.try_reserve_exact(count).is_err() {
        return Err(EntityError::Budget.into());
    }
    *bytes = bytes
        .checked_sub(values.capacity() * size_of::<T>())
        .ok_or(EntityError::Budget)?;
    Ok(values)
}

impl ColdPodMetricsSegmentBudget {
    fn preflight(self, names: usize) -> ColdPodSegmentBudget {
        // The single-metric validator owns a private pin, bitmap and index.
        // Reserve a build per name plus the common pin used for all reads.
        // No validator ever performs a storage read or keeps its pin alive.
        let builds = names + 1;
        let mut build = self.metrics.build;
        build.index.max_catalog_parts /= builds;
        build.index.max_index_bytes /= builds;
        build.max_staging_rows /= builds as u64;
        build.max_entity_bytes /= builds;
        ColdPodSegmentBudget {
            build,
            query: self.metrics.receipts.batch.query,
            window: self.metrics.receipts.batch.window,
            max_segments: self.max_segments,
            max_scan_bytes: self.metrics.objects.bytes,
            max_backfill_parts: self.metrics.objects.parts,
            max_samples: self.max_samples,
            deadline: self.deadline,
        }
    }
}

impl<'a> ColdPodMetricsRead<'a> {
    /// Resolve every metric over the original window. Each evidence interval
    /// needs one covering policy grant per name on this exact route and cut.
    /// Grants for a name must be disjoint and may cover multiple placements.
    /// Supply at most MAX_BATCH_SERIES times max_segments policy entries.
    /// Never use a policy boundary to trim or manufacture ownership evidence.
    /// Reject different path sets, even when their intersection is nonempty.
    pub fn prepare_segments<C: Clock>(
        pool: &impl SharedPoolLock<RealFs, C>,
        clock: &'a dyn Clock,
        history: &'a EntityHistory,
        grants: &[ColdPodRequest<'_>],
        request: ColdPodMetricsRequest<'a>,
        budget: ColdPodMetricsSegmentBudget,
    ) -> Result<ColdPodMetricsSegmentRead<'a>> {
        check_time(clock, budget.deadline)?;
        request.validate(budget.metrics.receipts.batch.max_series)?;
        if budget.max_segments == 0 {
            return Err(Error::SegmentLimit);
        }
        if grants.len() > budget.max_segments.saturating_mul(MAX_BATCH_SERIES) {
            return Err(EntityError::Budget.into());
        }
        let preflight = budget.preflight(request.metrics.len());
        let mut build = preflight.build;
        let mut policies = reserve(request.metrics.len(), &mut build.max_entity_bytes)?;
        for &metric in request.metrics {
            policies.push(request.grant_ranges(grants, metric, &mut build.max_entity_bytes)?);
        }
        let (snapshot, directory, mut bytes) = MetricSnapshot::pin(pool, history, request, build)?;
        let checked = SnapshotPool::new(pool, &snapshot);
        let mut bindings = Vec::new();
        for (column, policy) in policies.iter().enumerate() {
            check_time(clock, budget.deadline)?;
            // Reuse the native segment validator for the complete history,
            // including explicit upstream UIDs and overlapping physical IDs.
            // Its private plan cannot export IDs. Materialize them only from
            // the common bitmap, with the same directory held across checks.
            let single = ColdPodRequest {
                window: request.window,
                owner: request.owner,
                pod_uid: request.pod_uid,
                metric: request.metrics[column],
            };
            let validated =
                ColdPodSegmentRead::prepare::<C>(&checked, clock, history, single, preflight);
            checked.check()?;
            drop(validated?);
            snapshot.bind_column(
                &directory,
                column,
                policy,
                &mut bindings,
                &mut bytes,
                budget.max_segments,
            )?;
        }
        drop(directory);
        snapshot.check_snapshot(pool, &bindings)?;
        check_time(clock, budget.deadline)?;
        let count = bindings.len();
        if count == 0 {
            return Err(ColdPodError::UnknownBinding.into());
        }
        let mut limits = budget.metrics.limits();
        // The batch reader cannot report the pre-filter counts of hidden
        // rows, payload or active series. Reserve equal shares for those
        // three only. Skew can cause a conservative refusal.
        limits.batch.window.max_selected_rows /= count as u64;
        limits.batch.window.max_payload_bytes /= count;
        limits.batch.window.max_series_quota /= count;
        let output = ColdPodMetricsSegments {
            request,
            manifest_seq: snapshot.manifest_seq,
            directory_reset_gen: snapshot.directory_reset_gen,
            segments: reserve(count, &mut bytes)?,
            recovery: ObjectReads::default(),
            query: ObjectReads::default(),
        };
        Ok(ColdPodMetricsSegmentRead {
            snapshot,
            bindings,
            clock,
            deadline: budget.deadline,
            limits,
            samples_left: budget.max_samples,
            estimate_bytes: bytes,
            output,
        })
    }
}

impl ColdPodMetricsRequest<'_> {
    fn grant_ranges(
        self,
        grants: &[ColdPodRequest<'_>],
        name: &str,
        bytes: &mut usize,
    ) -> Result<Vec<TimeRange>> {
        let matching = grants.iter().filter(|g| g.metric == name);
        let mut ranges = reserve(matching.clone().count(), bytes)?;
        for grant in matching {
            let range = grant.window.range;
            if !self.same_route(grant) || range.min_ts > range.max_ts {
                return Err(EntityError::ScopeMismatch.into());
            }
            ranges.push(range);
        }
        ranges.sort_unstable();
        if ranges.is_empty() || ranges.windows(2).any(|p| p[0].max_ts >= p[1].min_ts) {
            return Err(EntityError::ScopeMismatch.into());
        }
        Ok(ranges)
    }
}

impl<'a> MetricSnapshot<'a> {
    fn bind_column(
        &self,
        directory: &Arc<ReplicaSeriesDirectory>,
        column: usize,
        policy: &[TimeRange],
        bindings: &mut Vec<MetricBinding<'a>>,
        bytes: &mut usize,
        max_segments: usize,
    ) -> Result<()> {
        let request = self.request;
        let window = request.window;
        let ids = self.bitmap.select_ids(
            directory,
            window.scope_id,
            window.watermark,
            window.range,
            EntityQuery {
                entity: Entity::Pod(request.pod_uid),
                metric: request.metrics[column],
                labels: &[],
                max_bytes: self.bitmap.read_bytes(),
            },
        )?;
        let count = ids.iter().try_fold(0usize, |n, &id| {
            n.checked_add(self.bitmap.windows(id).count())
                .filter(|&n| n <= max_segments)
                .ok_or(Error::SegmentLimit)
        })?;
        if count == 0 || (column != 0 && count != bindings.len()) {
            return Err(ColdPodError::UnknownBinding.into());
        }
        if column == 0 {
            *bindings = reserve(count, bytes)?;
        }
        for id in ids {
            for range in self.bitmap.windows(id) {
                let at = policy.partition_point(|grant| grant.max_ts < range.min_ts);
                if !policy
                    .get(at)
                    .is_some_and(|grant| grant.contains_range(range))
                {
                    return Err(EntityError::ScopeMismatch.into());
                }
                let path = self
                    .bitmap
                    .placement_at(id, range.min_ts)
                    .ok_or(ColdPodError::UnknownBinding)?;
                if path.owner != request.owner
                    || path.pod_uid != request.pod_uid
                    || self.bitmap.placement_at(id, range.max_ts) != Some(path)
                {
                    return Err(EntityError::AmbiguousHistory.into());
                }
                if column == 0 {
                    // The IDs, grants and output headers are all bounded by
                    // the name cap, even for intervals with no samples.
                    let names = request.metrics.len();
                    *bytes = bytes
                        .checked_sub(names * METRIC_BYTES)
                        .ok_or(EntityError::Budget)?;
                    let mut ids = Vec::with_capacity(names);
                    ids.push(id);
                    bindings.push(MetricBinding {
                        range,
                        placement: path,
                        ids,
                    });
                } else {
                    // A different physical series order is fine. Require a
                    // bijection on exact intervals and paths, including gaps.
                    let at = bindings
                        .binary_search_by_key(&range, |b| b.range)
                        .map_err(|_| ColdPodError::UnknownBinding)?;
                    let binding = &mut bindings[at];
                    if binding.placement != path
                        || binding.ids.len() != column
                        || binding.ids.contains(&id)
                    {
                        return Err(EntityError::AmbiguousHistory.into());
                    }
                    binding.ids.push(id);
                }
            }
        }
        if column == 0 {
            bindings.sort_unstable_by_key(|b| b.range);
            if bindings
                .windows(2)
                .any(|p| p[0].range.max_ts >= p[1].range.min_ts)
            {
                return Err(ColdPodError::MultipleSeries.into());
            }
        }
        Ok(())
    }
}

impl<'a> ColdPodMetricsSegmentRead<'a> {
    /// Use an independent empty projection and an exclusive, stats-enabled,
    /// zero-cache tier. No intermediate binding or receipt is returned.
    /// Each selection includes the exemplar supplement. See [`Self::read_samples_only`].
    pub fn read<C: Clock, S: PartObjects>(
        self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ReceiptSource<'_, S>,
    ) -> Result<ColdPodMetricsSegments<'a>> {
        self.read_with(pool, source, RestartCandidates::WithExemplars)
    }

    /// Like [`Self::read`], skipping the exemplar supplement in both phases
    /// of every segment. A shared sample candidate costs one GET per phase
    /// in each segment that selects it. Empty confirmed segments remain in
    /// the result. [`Self::estimate`] still previews the default read.
    pub fn read_samples_only<C: Clock, S: PartObjects>(
        self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ReceiptSource<'_, S>,
    ) -> Result<ColdPodMetricsSegments<'a>> {
        self.read_with(pool, source, RestartCandidates::SamplesOnly)
    }

    fn read_with<C: Clock, S: PartObjects>(
        mut self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ReceiptSource<'_, S>,
        selection: RestartCandidates,
    ) -> Result<ColdPodMetricsSegments<'a>> {
        for binding in &self.bindings {
            check_time(self.clock, self.deadline)?;
            let (batch, candidates) = self.snapshot.read_binding(
                pool,
                ReceiptSource {
                    local_root: source.local_root,
                    tier: &mut *source.tier,
                },
                binding,
                self.limits,
                selection,
            )?;
            check_time(self.clock, self.deadline)?;
            for metric in &batch.metrics {
                self.samples_left = self
                    .samples_left
                    .checked_sub(metric.samples.len())
                    .ok_or(Error::SampleLimit)?;
            }
            charge(
                &mut self.limits,
                batch.access,
                batch.work,
                candidates,
                batch.access.archived_parts,
                batch.access.backfill_bytes,
            )?;
            // The combined allowance reserved equal uncached GETs for
            // both phases, so each sum fits even at the maximum allowance.
            self.output.recovery.gets += batch.recovery.gets;
            self.output.recovery.bytes += batch.recovery.bytes;
            self.output.query.gets += batch.query.gets;
            self.output.query.bytes += batch.query.bytes;
            self.output.segments.push(ColdPodMetricsSegment {
                placement: binding.placement,
                batch,
            });
        }
        self.snapshot.check_snapshot(pool, &self.bindings)?;
        check_time(self.clock, self.deadline)?;
        Ok(self.output)
    }
}

fn charge(
    left: &mut BatchReceiptLimits,
    access: ColdWindowAccess,
    work: BatchReceiptWork,
    candidates: usize,
    parts: usize,
    bytes: usize,
) -> Result<()> {
    // Preview supplies the unique union explicitly because its access
    // counters cover selection only. The reader verifies every touched
    // part is archived and both phases fetch exactly that union.
    for (remaining, used) in [
        (
            &mut left.batch.query.max_examined_parts,
            access.examined_parts,
        ),
        (&mut left.batch.query.max_index_blocks, access.index_blocks),
        (&mut left.batch.query.max_candidates, candidates),
        (&mut left.total.max_examined_parts, work.examined_parts),
        (&mut left.total.max_index_blocks, work.index_blocks),
        (&mut left.total.max_candidates, work.candidates),
        (&mut left.max_snapshot_parts, work.snapshot_parts),
        (&mut left.batch.window.max_parts, parts),
        (&mut left.batch.window.max_backfill_bytes, bytes),
        (&mut left.recovery.parts, parts),
        (&mut left.recovery.bytes, bytes),
    ] {
        *remaining =
            remaining
                .checked_sub(used)
                .ok_or(ColdPodError::Cold(ColdWindowError::Index(
                    ColdIndexError::QueryBudget,
                )))?;
    }
    Ok(())
}

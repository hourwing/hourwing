// SPDX-License-Identifier: Apache-2.0
//! Consume the existing, fully authorized segment plan with live receipts.
//! The tiered batch reader owns all hot pins, object reads and LWW decisions.

mod estimate;

use super::super::ColdPodMetricSamples;
use super::{
    check_time, BatchReceiptLimits, Clock, ColdIndexError, ColdPodError, ColdPodMetrics,
    ColdPodMetricsSegment, ColdPodMetricsSegmentRead, ColdPodMetricsSegments, ColdWindowError,
    Error, ObjectReads, PartObjects, RealFs, Result, SharedPoolLock, SnapshotPool,
};
use crate::store_pool::cold_index::{
    receipts::batch::BatchReceiptWork,
    window::{batch::ColdBatchLimits, ColdWindowSource},
};
use hourwing_tablet_contract::ContractError;

enum ArchiveCandidates {
    WithExemplars,
    SamplesOnly,
}

impl<'a> ColdPodMetricsSegmentRead<'a> {
    /// Read committed staging, L0 and archived L1+ together at the prepared
    /// cut. Supply the host's verified receipts, a separate empty projection
    /// and an exclusive, stats-enabled zero-capacity tier. No recovery runs.
    ///
    /// Each batch's `covered_l1` applies to all three layers here. Its
    /// `access` and `query` describe the L1 union, `recovery` is zero and
    /// `work` is the conservative planner reservation including hot pins.
    /// Empty authorized intervals and unconfirmed ranges retain their usual
    /// meanings. Return nothing if any grant, read or final check fails.
    ///
    /// The prepared plan retains only paired object reservations. Both
    /// halves can pay for reads, but an odd remainder or a lower recovery
    /// ceiling is unavailable. Uneven planner costs, insufficient headroom
    /// for a pool-wide pin or repeated references under a tight GET limit
    /// can also cause a conservative refusal.
    ///
    /// This includes the archive's exemplar supplement even though the
    /// result contains only samples. See [`Self::read_tiered_samples_only`].
    pub fn read_tiered<C: Clock, S: PartObjects>(
        self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ColdWindowSource<'_, S>,
    ) -> Result<ColdPodMetricsSegments<'a>> {
        self.read_tiered_with(pool, source, ArchiveCandidates::WithExemplars)
    }

    /// Like [`Self::read_tiered`], but omit the extra L1 candidates for
    /// exemplars. Each segment still verifies and charges whole selected
    /// objects, including mixed parts and uncertain sample candidates.
    /// Hot reads can consume probes, so the live selection can exceed the
    /// `samples` preview from [`Self::estimate_tiered`].
    pub fn read_tiered_samples_only<C: Clock, S: PartObjects>(
        self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ColdWindowSource<'_, S>,
    ) -> Result<ColdPodMetricsSegments<'a>> {
        self.read_tiered_with(pool, source, ArchiveCandidates::SamplesOnly)
    }

    fn read_tiered_with<C: Clock, S: PartObjects>(
        mut self,
        pool: &impl SharedPoolLock<RealFs, C>,
        source: ColdWindowSource<'_, S>,
        candidates: ArchiveCandidates,
    ) -> Result<ColdPodMetricsSegments<'a>> {
        let mut left = Remaining::new(self.limits, self.bindings.len());
        let checked = SnapshotPool::new(pool, &self.snapshot);
        let request = self.snapshot.request;
        let index = &self.snapshot.index;
        for binding in &self.bindings {
            check_time(self.clock, self.deadline)?;
            self.snapshot
                .check_snapshot(pool, std::slice::from_ref(binding))?;
            let (window, grants) = self.snapshot.binding_grants(binding);
            let limits = left.admit(source.receipts.len());
            check_time(self.clock, self.deadline)?;
            let source = ColdWindowSource { ..source };
            let result = match candidates {
                ArchiveCandidates::WithExemplars => index.query_tiered_batch_samples::<C, S>(
                    &checked,
                    &grants,
                    &binding.ids,
                    window,
                    source,
                    limits,
                ),
                ArchiveCandidates::SamplesOnly => index.query_tiered_batch_samples_only::<C, S>(
                    &checked,
                    &grants,
                    &binding.ids,
                    window,
                    source,
                    limits,
                ),
            };
            checked.check()?;
            let result = result.map_err(ColdPodError::from)?;
            check_time(self.clock, self.deadline)?;
            if result.watermark != window.watermark || result.series.len() != binding.ids.len() {
                return Err(ColdPodError::StaleSnapshot.into());
            }
            let access = result.l1;
            left.charge(
                result.l0_parts,
                access.archived_parts,
                access.backfill_bytes,
            )?;
            let directory = self
                .snapshot
                .directory
                .upgrade()
                .ok_or(ColdPodError::StaleSnapshot)?;
            // Preparation reserved METRIC_BYTES for these IDs, grants and
            // output headers. Move the original winners without cloning them.
            let mut metrics = Vec::with_capacity(binding.ids.len());
            for ((&id, &metric), series) in
                binding.ids.iter().zip(request.metrics).zip(result.series)
            {
                if series.series_id != id {
                    return Err(
                        ContractError::CorruptFormat("wrong tiered Pod metric series").into(),
                    );
                }
                self.samples_left = self
                    .samples_left
                    .checked_sub(series.samples.len())
                    .ok_or(Error::SampleLimit)?;
                let mut previous = None;
                for sample in &series.samples {
                    check_time(self.clock, self.deadline)?;
                    let ts = sample.timestamp_ms;
                    if sample.series_id != id
                        || !sample.origin.is_visible_at(window.watermark)
                        || !directory.covers_series_origin(window.scope_id, id, sample.origin)
                        || !(binding.range.min_ts..=binding.range.max_ts).contains(&ts)
                        || self.snapshot.bitmap.placement_at(id, ts) != Some(binding.placement)
                        || previous.is_some_and(|last| last >= ts)
                    {
                        return Err(ContractError::CorruptFormat(
                            "unbound tiered Pod metric sample",
                        )
                        .into());
                    }
                    previous = Some(ts);
                }
                metrics.push(ColdPodMetricSamples {
                    metric,
                    series_id: id,
                    samples: series.samples,
                });
            }
            // The inner reader verifies the zero-cache deltas against these
            // exact counts. Both sums fit the original object reservation.
            let query = ObjectReads {
                gets: access.archived_parts as u64,
                bytes: access.backfill_bytes as u64,
            };
            self.output.query.gets += query.gets;
            self.output.query.bytes += query.bytes;
            self.output.segments.push(ColdPodMetricsSegment {
                placement: binding.placement,
                batch: ColdPodMetrics {
                    owner: request.owner,
                    pod_uid: request.pod_uid,
                    covered_l1: window,
                    metrics,
                    access,
                    work: BatchReceiptWork {
                        selections: 1,
                        examined_parts: limits.query.max_examined_parts,
                        index_blocks: limits.query.max_index_blocks,
                        candidates: limits.query.max_candidates,
                        // No restart scheduler checks or catalog copies.
                        snapshot_parts: 0,
                    },
                    recovery: ObjectReads::default(),
                    query,
                },
            });
        }
        self.snapshot.check_snapshot(pool, &self.bindings)?;
        check_time(self.clock, self.deadline)?;
        Ok(self.output)
    }
}

struct Remaining {
    batch: ColdBatchLimits,
    gets: usize,
}

impl Remaining {
    fn new(limits: BatchReceiptLimits, segments: usize) -> Self {
        let mut batch = limits.batch;
        // prepare_segments already split selected rows, payload and active
        // series. The inner reader reports only L1 probes, so reserve a
        // share of both planner ceilings for all layers before each call.
        let query = &mut batch.query;
        let total = limits.total;
        query.max_examined_parts =
            query.max_examined_parts.min(total.max_examined_parts) / segments;
        query.max_index_blocks = query.max_index_blocks.min(total.max_index_blocks) / segments;
        query.max_candidates = query.max_candidates.min(total.max_candidates) / segments;
        batch.window.max_backfill_bytes = batch
            .window
            .max_backfill_bytes
            .min(limits.recovery.bytes.saturating_mul(2));
        Self {
            batch,
            gets: limits.recovery.parts.saturating_mul(2),
        }
    }

    fn admit(&self, receipts: usize) -> ColdBatchLimits {
        let mut batch = self.batch;
        // The inner reader fetches at most once per receipt. If that bound
        // is too large, cap references before deduplication, including pins.
        // A zero byte budget still permits windows with only hot samples.
        if self.gets == 0 {
            batch.window.max_backfill_bytes = 0;
        } else if self.gets < receipts {
            batch.query.max_candidates = batch.query.max_candidates.min(self.gets);
        }
        batch
    }

    fn charge(&mut self, l0: usize, gets: usize, bytes: usize) -> Result<()> {
        let window = &mut self.batch.window;
        let exhausted = || ColdPodError::Cold(ColdWindowError::Index(ColdIndexError::QueryBudget));
        let scans = l0.checked_add(gets).ok_or_else(exhausted)?;
        for (left, used) in [
            (&mut window.max_parts, scans),
            (&mut self.gets, gets),
            (&mut window.max_backfill_bytes, bytes),
        ] {
            *left = left.checked_sub(used).ok_or_else(exhausted)?;
        }
        Ok(())
    }
}

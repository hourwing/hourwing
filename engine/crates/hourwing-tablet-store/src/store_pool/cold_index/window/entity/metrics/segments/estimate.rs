// SPDX-License-Identifier: Apache-2.0

use super::super::ColdPodMetricsEstimate;
use super::{
    charge, check_time, reserve, unconfirmed_ranges, Clock, ColdPodMetricsSegmentRead, ObjectReads,
    RealFs, RestartCandidates, Result, SharedPoolLock, TimeRange,
};

/// Object costs in evidence order. A part spanning two confirmed intervals
/// counts once in each interval, per applicable phase.
#[derive(Debug, PartialEq, Eq)]
pub struct ColdPodMetricsSegmentsEstimate {
    pub requested: TimeRange,
    pub segments: Vec<ColdPodMetricsEstimate>,
    pub recovery: ObjectReads,
    pub query: ObjectReads,
    pub total: ObjectReads,
}

impl ColdPodMetricsSegmentsEstimate {
    pub(super) fn new(plan: &ColdPodMetricsSegmentRead<'_>, bytes: &mut usize) -> Result<Self> {
        Ok(Self {
            requested: plan.snapshot.request.window.range,
            segments: reserve(plan.bindings.len(), bytes)?,
            recovery: ObjectReads::default(),
            query: ObjectReads::default(),
            total: ObjectReads::default(),
        })
    }

    // Both readers bound the sum of all phases by the plan's object budget.
    pub(super) fn push(&mut self, segment: ColdPodMetricsEstimate) {
        for (sum, cost) in [
            (&mut self.recovery, segment.recovery),
            (&mut self.query, segment.query),
            (&mut self.total, segment.total),
        ] {
            sum.gets += cost.gets;
            sum.bytes += cost.bytes;
        }
        self.segments.push(segment);
    }

    /// Evidence gaps exclude confirmed intervals with zero object cost.
    pub fn unconfirmed_ranges(&self) -> impl Iterator<Item = TimeRange> + '_ {
        unconfirmed_ranges(self.requested, self.segments.iter().map(|s| s.covered_l1))
    }
}

/// Two views of the same windows, never additive. Neither recovers receipts.
#[derive(Debug, PartialEq, Eq)]
pub struct ColdPodMetricsTieredEstimate {
    /// Only the sample candidates at the prepared per-interval probe allowance.
    pub samples: ColdPodMetricsSegmentsEstimate,
    /// Upper bound for the complete archive read, including possible probe
    /// shortfalls and the shared reader's extra exemplar-bearing parts.
    pub archive: ColdPodMetricsSegmentsEstimate,
}

impl ColdPodMetricsSegmentRead<'_> {
    /// Preview [`Self::read`] using local metadata only, without recovering
    /// receipts or contacting the object tier. The result must fit the
    /// remaining entity budget alongside the prepared plan. Nothing is
    /// authorized or reserved. The reader still validates the snapshot,
    /// objects, decoded payload, series quota and returned sample count.
    pub fn estimate<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
    ) -> Result<ColdPodMetricsSegmentsEstimate> {
        self.estimate_with(pool, RestartCandidates::WithExemplars)
    }

    /// Preview [`Self::read_samples_only`] from metadata alone. Keep confirmed
    /// intervals even at zero cost. Each interval charges its own union of
    /// sample candidates, including mixed and unverified parts, against the
    /// shared limits of [`Self::estimate`]. No receipts or objects are read.
    pub fn estimate_samples_only<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
    ) -> Result<ColdPodMetricsSegmentsEstimate> {
        self.estimate_with(pool, RestartCandidates::SamplesOnly)
    }

    fn estimate_with<C: Clock>(
        &self,
        pool: &impl SharedPoolLock<RealFs, C>,
        candidates: RestartCandidates,
    ) -> Result<ColdPodMetricsSegmentsEstimate> {
        check_time(self.clock, self.deadline)?;
        let mut left = self.limits;
        let mut bytes = self.estimate_bytes;
        let mut output = ColdPodMetricsSegmentsEstimate::new(self, &mut bytes)?;
        for binding in &self.bindings {
            check_time(self.clock, self.deadline)?;
            let batch = self
                .snapshot
                .estimate_binding(pool, binding, left, candidates)?;
            check_time(self.clock, self.deadline)?;
            charge(
                &mut left,
                batch.window.access,
                batch.work,
                batch.window.candidates,
                batch.window.parts.len(),
                batch.window.unique_bytes,
            )?;
            output.push(ColdPodMetricsEstimate::from_batch(binding.range, batch));
        }
        self.snapshot.check_snapshot(pool, &self.bindings)?;
        check_time(self.clock, self.deadline)?;
        Ok(output)
    }
}

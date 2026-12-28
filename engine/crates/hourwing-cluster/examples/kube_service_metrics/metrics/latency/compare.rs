// SPDX-License-Identifier: Apache-2.0

use super::{
    batch::Batch, check_output, Budget, Clock, Error, Fs, Grant, LatencyLink, LatencyReport,
    Membership, Meter, PersistentTabletPool, Result, Serialize, ServiceMetrics,
};

/// Each side keeps its own registration order, raw buckets and observations.
/// A recurring Pod UID does not imply counter continuity across the split.
#[derive(Debug, PartialEq, Serialize)]
pub struct LatencyComparison<'a> {
    pub before: Vec<LatencyReport<'a>>,
    pub after: Vec<LatencyReport<'a>>,
}

impl ServiceMetrics<'_> {
    /// Compare [from_ms, split_ms) and [split_ms, until_ms) for one Service
    /// UID, tablet and metric. Only these bounds come from the end user.
    /// The host registers a nonempty set of distinct Pod UIDs per window.
    /// There is no combined quantile or attribution of requests to the VIP.
    ///
    /// Both windows share one grant, deadline, committed cut and read budget.
    /// A denial or failed read discards both sides. Gaps stay local to a Pod
    /// and window, exactly as in a single read.
    pub fn compare_latency<'q, F: Fs, C: Clock>(
        &self,
        before: &[LatencyLink<'q>],
        after: &[LatencyLink<'q>],
        grant: &Grant<'q>,
        pool: &PersistentTabletPool<F, C>,
        [from_ms, split_ms, until_ms]: [i64; 3],
        budget: Budget,
    ) -> Result<LatencyComparison<'q>> {
        let mut meter = Meter::new(budget);
        if from_ms >= split_ms || split_ms >= until_ms {
            return Err(Error::InvalidInput);
        }
        let before = Batch::register(before, grant, from_ms, split_ms, budget, &mut meter)?;
        let after = Batch::register(after, grant, split_ms, until_ms, budget, &mut meter)?;
        before.check_peer(&after)?;

        // Preflight the full grant before any pin. Share one plan allocation.
        // A segment straddling the split belongs to both slices and costs
        // two sets of queries. Each scan pins only its own half-open range.
        let plan = self.plan(grant, from_ms, until_ms, budget, &meter)?;
        let left = &plan[..plan.partition_point(|s| s.from_ms < split_ms)];
        let right = &plan[plan.partition_point(|s| s.until_ms <= split_ms)..];
        let mut queries = budget.max_queries.min(Budget::MAX.max_queries);
        for segment in left.iter().chain(right) {
            if let Membership::Known(set) = &segment.membership {
                queries = queries
                    .checked_sub(set.backends.len())
                    .ok_or(Error::Budget)?;
            }
        }

        let mut watermark = None;
        let comparison = LatencyComparison {
            before: before.scan(self, pool, left, &mut watermark, &mut meter)?,
            after: after.scan(self, pool, right, &mut watermark, &mut meter)?,
        };
        check_output(&comparison, budget, &meter)?;
        Ok(comparison)
    }
}

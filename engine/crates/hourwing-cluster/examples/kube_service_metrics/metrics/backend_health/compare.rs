// SPDX-License-Identifier: Apache-2.0

use super::{
    latency, register, BackendHealth, Budget, Clock, CounterLink, Error, Fs, Grant, HealthRead,
    LatencyLink, PersistentTabletPool, Result, Serialize, ServiceMetrics,
};

/// Independent evidence by Service UID and Pod UID, including each metric's
/// own scrape bounds and gaps. No Service P99 or VIP traffic is inferred.
#[derive(Debug, PartialEq, Serialize)]
pub struct BackendHealthComparison<'a> {
    pub before: BackendHealth<'a>,
    pub after: BackendHealth<'a>,
}

impl ServiceMetrics<'_> {
    /// Compare [from_ms, split_ms) and [split_ms, until_ms) with the same
    /// registrations and grants [requests, errors, latency buckets]. Only
    /// the three time bounds come from the end user. Both sides share one
    /// committed watermark, deadline and budget. Any failure rejects both.
    pub fn compare_backend_health<'q, F: Fs, C: Clock>(
        &'q self,
        counters: &CounterLink<'_>,
        links: &[LatencyLink<'q>],
        grants: [&Grant<'q>; 3],
        pool: &PersistentTabletPool<F, C>,
        [from_ms, split_ms, until_ms]: [i64; 3],
        budget: Budget,
    ) -> Result<BackendHealthComparison<'q>> {
        if from_ms >= split_ms || split_ms >= until_ms {
            return Err(Error::InvalidInput);
        }
        let mut read = HealthRead::new(counters, links, grants, budget)?;
        let before = [from_ms, split_ms];
        let after = [split_ms, until_ms];
        let first = register(links, grants[2], before, budget, &mut read.meter)?;
        let second = register(links, grants[2], after, budget, &mut read.meter)?;

        // Authorize the complete history before the first pin. A segment
        // spanning the split costs two sets of pins, each clipped to its
        // own window so even a returning UID starts with fresh baselines.
        let plan = self.plan_for(&grants, [from_ms, until_ms], budget, &read.meter)?;
        let left = &plan[..plan.partition_point(|s| s.from_ms < split_ms)];
        let right = &plan[plan.partition_point(|s| s.until_ms <= split_ms)..];
        read.charge_queries(left)?;
        read.charge_queries(right)?;
        let watermark = Self::watermark(pool, grants[0].tablet)?;
        let result = BackendHealthComparison {
            before: read.scan(self, pool, left, before, watermark, first)?,
            after: read.scan(self, pool, right, after, watermark, second)?,
        };
        latency::check_output(&result, budget, &read.meter)?;
        Ok(result)
    }
}

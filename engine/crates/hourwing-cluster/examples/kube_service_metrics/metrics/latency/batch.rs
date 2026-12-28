// SPDX-License-Identifier: Apache-2.0

use super::{
    check_output, history, Budget, Clock, Error, Fs, Grant, LatencyLink, LatencyReport, Meter,
    PersistentTabletPool, ReadWatermark, Result, SeriesId, ServiceMetrics,
};

impl ServiceMetrics<'_> {
    /// Read distinct registered backends of one Service UID in input order.
    /// One grant fixes the owner, tablet, VIP and metric. Only the half-open
    /// window comes from the caller. Each report keeps its own buckets and
    /// estimate or gap. No Service quantile or VIP traffic share is inferred.
    ///
    /// The batch is bounded by max_endpoints even outside known membership.
    /// Any denial, storage error or exhausted limit rejects the entire batch.
    pub fn read_latency_batch<'q, F: Fs, C: Clock>(
        &self,
        links: &[LatencyLink<'q>],
        grant: &Grant<'q>,
        pool: &PersistentTabletPool<F, C>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
    ) -> Result<Vec<LatencyReport<'q>>> {
        let mut meter = Meter::new(budget);
        let batch = Batch::register(links, grant, from_ms, until_ms, budget, &mut meter)?;
        let plan = self.plan(grant, from_ms, until_ms, budget, &meter)?;
        let reports = batch.scan(self, pool, &plan, &mut None, &mut meter)?;
        check_output(&reports, budget, &meter)?;
        Ok(reports)
    }
}

pub(super) struct Batch<'links, 'q> {
    links: &'links [LatencyLink<'q>],
    reports: Vec<LatencyReport<'q>>,
    series: Vec<SeriesId>,
}

impl<'links, 'q> Batch<'links, 'q> {
    pub(super) fn register(
        links: &'links [LatencyLink<'q>],
        grant: &Grant<'q>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
        meter: &mut Meter,
    ) -> Result<Self> {
        let first = links.first().ok_or(Error::InvalidInput)?;
        if links.len() > budget.max_endpoints.min(Budget::MAX.max_endpoints) {
            return Err(Error::Budget);
        }
        let mut reports = Vec::new();
        meter.reserve(&mut reports, links.len())?;
        for (i, link) in links.iter().enumerate() {
            meter.remaining()?;
            if link.service_uid != first.service_uid {
                return Err(Error::Forbidden);
            }
            let buckets = link.register(grant, meter)?;
            if links[..i].iter().any(|other| other.pod_uid == link.pod_uid) {
                return Err(Error::InvalidInput);
            }
            reports.push(link.report(grant, from_ms, until_ms, buckets)?);
        }
        Ok(Self {
            links,
            reports,
            series: check_series(links, meter)?,
        })
    }

    // Each batch has distinct UIDs and series. A repeated series across
    // the split must still belong to the same Pod, even without samples.
    pub(super) fn check_peer(&self, other: &Self) -> Result<()> {
        if self.links[0].service_uid != other.links[0].service_uid {
            return Err(Error::Forbidden);
        }
        for link in other.links {
            let prior = self
                .links
                .iter()
                .find(|p| p.pod_uid == link.pod_uid)
                .map_or(&[][..], |p| p.buckets);
            for bucket in link.buckets {
                if self.series.binary_search(&bucket.series_id).is_ok()
                    && !prior.iter().any(|b| b.series_id == bucket.series_id)
                {
                    return Err(Error::InvalidInput);
                }
            }
        }
        Ok(())
    }

    pub(super) fn scan<F: Fs, C: Clock>(
        mut self,
        source: &ServiceMetrics<'_>,
        pool: &PersistentTabletPool<F, C>,
        plan: &[history::Segment<'_>],
        watermark: &mut Option<ReadWatermark>,
        meter: &mut Meter,
    ) -> Result<Vec<LatencyReport<'q>>> {
        // plan charges max_queries for every historical member. Only a
        // single full-window set permits pins, at most one per distinct Pod.
        for (report, link) in self.reports.iter_mut().zip(self.links) {
            report.scan(source, pool, plan, link.counter_run, watermark, meter)?;
        }
        Ok(self.reports)
    }
}

// A series on this tablet cannot attest to two Pod UIDs, even when one
// has no samples. Registration has already bounded both dimensions.
fn check_series(links: &[LatencyLink<'_>], meter: &mut Meter) -> Result<Vec<SeriesId>> {
    let mut ids = Vec::new();
    meter.reserve(&mut ids, links.iter().map(|link| link.buckets.len()).sum())?;
    for link in links {
        ids.extend(link.buckets.iter().map(|bucket| bucket.series_id));
    }
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error::InvalidInput);
    }
    Ok(ids)
}

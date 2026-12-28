// SPDX-License-Identifier: Apache-2.0
//! Side-by-side evidence for one certified backend interval at a time.
//! Even equal scrape bounds and counts cannot identify the same requests,
//! attribute traffic to the VIP or establish a Service P99.

#[path = "backend_health/compare.rs"]
mod compare;

pub use compare::BackendHealthComparison;

use super::counters::{self, BackendInterval, CounterLink};
use super::latency::{self, LatencyLink, LatencyReport};
use super::{
    history, Budget, Clock, Error, Evidence, Fs, Grant, Members, Membership, Meter,
    PersistentTabletPool, ReadWatermark, Report, Result, Serialize, ServiceMetrics,
};

#[derive(Debug, PartialEq, Serialize)]
pub struct BackendHealth<'a> {
    /// Keep both raw timelines, including unknown and witnessed empty sets.
    pub requests: Report<'a>,
    pub errors: Report<'a>,
    pub counter_period_ms: i64,
    pub counter_phase_ms: i64,
    pub intervals: Vec<HealthInterval<'a>>,
    /// Registered pairs with no certified membership anywhere in the window.
    /// These retain the single-reader gap and have no histogram pin.
    pub unproven_latency: Vec<LatencyReport<'a>>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct HealthInterval<'a> {
    pub counters: BackendInterval<'a>,
    /// None means no histogram registered for this (Service UID, Pod UID).
    /// A registered histogram retains its own gaps, samples and bucket deltas.
    pub latency: Option<LatencyReport<'a>>,
    pub sample_bounds: SampleBounds,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SampleBounds {
    Same,
    Different,
    Incomplete,
}

impl<'a> HealthInterval<'a> {
    fn new(counters: BackendInterval<'a>, latency: Option<LatencyReport<'a>>) -> Self {
        let sample_bounds = match (
            &counters.observation,
            latency.as_ref().map(|r| &r.observation),
        ) {
            (
                counters::Observation::Sampled(change),
                Some(latency::Observation::Interval {
                    first_ms, last_ms, ..
                }),
            ) if (change.first_ms, change.last_ms) == (*first_ms, *last_ms) => SampleBounds::Same,
            (counters::Observation::Sampled(_), Some(latency::Observation::Interval { .. })) => {
                SampleBounds::Different
            }
            _ => SampleBounds::Incomplete,
        };
        Self {
            counters,
            latency,
            sample_bounds,
        }
    }
}

impl ServiceMetrics<'_> {
    /// Grants are [requests, errors, latency buckets]. Only the half-open
    /// window comes from the end user. The host registers one or more
    /// histograms, at most one per UID pair and max_endpoints in total.
    ///
    /// Use the same scalar scans and verified replay as read_counters, and
    /// the same bucket scan as read_latency. A single Meter replaces the
    /// standalone readers' separate allocations, point limits and deadlines.
    /// Every denial or failure discards all intervals.
    pub fn read_backend_health<'q, F: Fs, C: Clock>(
        &'q self,
        counters: &CounterLink<'_>,
        links: &[LatencyLink<'q>],
        grants: [&Grant<'q>; 3],
        pool: &PersistentTabletPool<F, C>,
        window: [i64; 2],
        budget: Budget,
    ) -> Result<BackendHealth<'q>> {
        let mut read = HealthRead::new(counters, links, grants, budget)?;
        let reports = register(links, grants[2], window, budget, &mut read.meter)?;
        let plan = self.plan_for(&grants, window, budget, &read.meter)?;
        read.charge_queries(&plan)?;
        let watermark = Self::watermark(pool, grants[0].tablet)?;
        let result = read.scan(self, pool, &plan, window, watermark, reports)?;
        latency::check_output(&result, budget, &read.meter)?;
        Ok(result)
    }
}

// One balance for the entire operation. Reserve scalar and histogram pins
// before opening storage, then debit only the replays the evidence requires.
struct HealthRead<'a, 'q> {
    counters: &'a CounterLink<'a>,
    links: &'a [LatencyLink<'q>],
    grants: [&'a Grant<'q>; 3],
    queries: usize,
    meter: Meter,
}

impl<'a, 'q> HealthRead<'a, 'q> {
    fn new(
        counters: &'a CounterLink<'a>,
        links: &'a [LatencyLink<'q>],
        grants: [&'a Grant<'q>; 3],
        budget: Budget,
    ) -> Result<Self> {
        let meter = Meter::new(budget);
        let [requests, errors, histogram] = grants;
        if counters.owner != requests.owner
            || counters.tablet != requests.tablet
            || counters.requests != requests.metric
            || counters.errors != errors.metric
        {
            return Err(Error::Forbidden);
        }
        if counters.requests == counters.errors
            || [counters.requests, counters.errors].contains(&histogram.metric)
            || !(1..=86_400_000).contains(&counters.period_ms)
            || !(0..counters.period_ms).contains(&counters.phase_ms)
        {
            return Err(Error::InvalidInput);
        }
        Ok(Self {
            counters,
            links,
            grants,
            queries: budget.max_queries.min(Budget::MAX.max_queries),
            meter,
        })
    }

    fn charge_queries(&mut self, plan: &[history::Segment<'_>]) -> Result<()> {
        for segment in plan {
            self.meter.remaining()?;
            if let Membership::Known(set) = &segment.membership {
                for backend in &set.backends {
                    let registered = self.links.iter().any(|link| {
                        link.service_uid == set.service_uid && link.pod_uid == backend.pod_uid
                    });
                    self.queries = self
                        .queries
                        .checked_sub(2 + usize::from(registered))
                        .ok_or(Error::Budget)?;
                }
            }
        }
        self.meter.remaining()?;
        Ok(())
    }

    fn scan<F: Fs, C: Clock>(
        &mut self,
        source: &'q ServiceMetrics<'_>,
        pool: &PersistentTabletPool<F, C>,
        plan: &[history::Segment<'q>],
        window: [i64; 2],
        watermark: ReadWatermark,
        mut unproven_latency: Vec<LatencyReport<'q>>,
    ) -> Result<BackendHealth<'q>> {
        let [requests, errors, histogram] = self.grants;
        let meter = &mut self.meter;
        let requests = source.read_planned(requests, pool, plan, window, watermark, meter)?;
        let errors = source.read_planned(errors, pool, plan, window, watermark, meter)?;
        check_replays(self.counters, &requests, &errors, &mut self.queries, meter)?;
        let changes = self.counters.intervals(pool, &requests, &errors, meter)?;
        let mut intervals = Vec::new();
        meter.reserve(&mut intervals, changes.len())?;
        let mut shared = Some(watermark);
        for change in changes {
            meter.remaining()?;
            let key = (change.service_uid, change.pod_uid);
            let Some(link) = self
                .links
                .iter()
                .find(|l| (l.service_uid, l.pod_uid) == key)
            else {
                intervals.push(HealthInterval::new(change, None));
                continue;
            };
            // Reuse the preflight allocation only for the first occurrence.
            // Even a returning UID needs a fresh baseline after a boundary.
            let mut report = match unproven_latency
                .iter()
                .position(|r| (r.service_uid, r.pod_uid) == key)
            {
                Some(i) => LatencyReport {
                    from_ms: change.from_ms,
                    until_ms: change.until_ms,
                    ..unproven_latency.remove(i)
                },
                None => link.report(
                    histogram,
                    change.from_ms,
                    change.until_ms,
                    link.register(histogram, meter)?,
                )?,
            };
            let i = plan.partition_point(|s| s.until_ms <= change.from_ms);
            let segment = plan.get(i).ok_or(Error::Unavailable)?;
            report.scan(
                source,
                pool,
                std::slice::from_ref(segment),
                link.counter_run,
                &mut shared,
                meter,
            )?;
            intervals.push(HealthInterval::new(change, Some(report)));
        }
        Ok(BackendHealth {
            requests,
            errors,
            counter_period_ms: self.counters.period_ms,
            counter_phase_ms: self.counters.phase_ms,
            intervals,
            unproven_latency,
        })
    }
}

fn register<'q>(
    links: &[LatencyLink<'q>],
    grant: &Grant<'q>,
    [from_ms, until_ms]: [i64; 2],
    budget: Budget,
    meter: &mut Meter,
) -> Result<Vec<LatencyReport<'q>>> {
    if links.is_empty() {
        return Err(Error::InvalidInput);
    }
    if links.len() > budget.max_endpoints.min(Budget::MAX.max_endpoints) {
        return Err(Error::Budget);
    }
    let mut reports = Vec::new();
    meter.reserve(&mut reports, links.len())?;
    for (i, link) in links.iter().enumerate() {
        meter.remaining()?;
        let buckets = link.register(grant, meter)?;
        if links[..i]
            .iter()
            .any(|l| (l.service_uid, l.pod_uid) == (link.service_uid, link.pod_uid))
        {
            return Err(Error::InvalidInput);
        }
        reports.push(link.report(grant, from_ms, until_ms, buckets)?);
    }
    // No bucket series can attest to two UID pairs, including absent ones.
    let mut ids = Vec::new();
    meter.reserve(&mut ids, links.iter().map(|l| l.buckets.len()).sum())?;
    for link in links {
        ids.extend(link.buckets.iter().map(|b| b.series_id));
    }
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Error::InvalidInput);
    }
    Ok(reports)
}

// Count exactly the two-ID pins that Pair::verify will open. A missing,
// unregistered or mixed pair has no replay. The replay itself charges
// every visited row to the same point balance, including stale winners.
fn check_replays(
    link: &CounterLink<'_>,
    requests: &Report<'_>,
    errors: &Report<'_>,
    remaining: &mut usize,
    meter: &Meter,
) -> Result<()> {
    for (left, right) in requests.segments.iter().zip(&errors.segments) {
        meter.remaining()?;
        let (
            Members::Known {
                service_uid,
                backends: a,
                ..
            },
            Members::Known { backends: b, .. },
        ) = (&left.membership, &right.membership)
        else {
            continue;
        };
        for (total, failed) in a.iter().zip(b) {
            let (Some(source), Evidence::Observed(x), Evidence::Observed(y)) = (
                link.sources.get(&(*service_uid, total.pod_uid)),
                &total.evidence,
                &failed.evidence,
            ) else {
                continue;
            };
            if source.requests != source.errors
                && x.iter().all(|p| p.series_id == source.requests)
                && y.iter().all(|p| p.series_id == source.errors)
            {
                *remaining = remaining.checked_sub(1).ok_or(Error::Budget)?;
            }
        }
    }
    Ok(())
}

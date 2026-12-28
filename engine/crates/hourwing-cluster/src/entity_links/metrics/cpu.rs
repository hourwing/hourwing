// SPDX-License-Identifier: Apache-2.0
//! Opt-in container CPU evidence. Register at most three exact selectors for
//! one Pod issuer. Use `cpu=total` or a particular CPU when the exporter has
//! that dimension. Unfiltered series stay separate even at the same instant.
//! No inferred cadence, lookback, extrapolation or restart count.

use super::{
    Clock, EntityHistory, EntityScope, Fs, LinkError, MetricBinding, MetricBudget, MetricSample,
    PersistentTabletPool, PodGrant, PodMetrics, Registration, ReplicaSeriesDirectory, Result,
    SampleValue, SeriesDef, SeriesId, TimeRange, TimedSample,
};

/// The issuer vouches for the metric's meaning, including its unit. CFS
/// throttled *seconds* are not a count of throttled scheduling periods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CpuCounter {
    UsageSeconds,
    CfsPeriods,
    CfsThrottledPeriods,
}

pub type CpuBinding<'a> = MetricBinding<'a, CpuCounter>;
pub type CpuSample = MetricSample<CpuReading>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CpuReading {
    /// Original counter start, zero when unspecified by the writer.
    pub start_timestamp_ms: i64,
    pub amount: CpuAmount,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CpuAmount {
    Seconds(f64),
    Periods(u64),
    Stale,
    /// Original bits, including non-stale NaNs and unusable period counts.
    InvalidFloat(u64),
}

impl CpuReading {
    fn decode(resource: CpuCounter, row: &TimedSample) -> Result<Self> {
        let amount = match &row.value {
            SampleValue::Histogram(h) if h.is_stale() => CpuAmount::Stale,
            SampleValue::Histogram(_) => return Err(LinkError::Unavailable),
            SampleValue::Float(v) if v.to_bits() == hourwing_promql::STALE_NAN => CpuAmount::Stale,
            SampleValue::Float(v) => {
                if !v.is_finite() || *v < 0.0 {
                    CpuAmount::InvalidFloat(v.to_bits())
                } else if resource == CpuCounter::UsageSeconds {
                    CpuAmount::Seconds(*v)
                } else if v.fract() == 0.0 && *v < (1_u64 << 53) as f64 {
                    // Above the safe integer range adjacent counts can alias.
                    CpuAmount::Periods(*v as u64)
                } else {
                    CpuAmount::InvalidFloat(v.to_bits())
                }
            }
        };
        Ok(Self {
            start_timestamp_ms: row.start_timestamp_ms,
            amount,
        })
    }

    fn number(self) -> Evidence<f64> {
        match self.amount {
            CpuAmount::Seconds(v) => Ok(v),
            CpuAmount::Periods(n) => Ok(n as f64),
            CpuAmount::Stale => Err(CpuGap::Stale),
            CpuAmount::InvalidFloat(_) => Err(CpuGap::Invalid),
        }
    }
}

#[derive(Default)]
pub struct CpuLinks<'a>(Option<Registration<'a, CpuCounter>>);

impl<'a> CpuLinks<'a> {
    /// No built-in bindings. Reject known cAdvisor unit/meaning conflicts
    /// even if a seconds counter happens to have integral values.
    pub fn for_pods(
        owner: EntityScope<'a>,
        history: &'a EntityHistory,
        bindings: &'a [CpuBinding<'a>],
    ) -> Result<Self> {
        let registration = Registration::new(owner, history, bindings)?;
        for b in bindings {
            let expected = match b.metric {
                "container_cpu_usage_seconds_total" => CpuCounter::UsageSeconds,
                "container_cpu_cfs_periods_total" => CpuCounter::CfsPeriods,
                "container_cpu_cfs_throttled_periods_total" => CpuCounter::CfsThrottledPeriods,
                "container_cpu_cfs_throttled_seconds_total" => return Err(LinkError::InvalidInput),
                _ => continue,
            };
            if b.resource != expected {
                return Err(LinkError::InvalidInput);
            }
        }
        Ok(Self(Some(registration)))
    }

    pub fn read<'q, F: Fs, C: Clock>(
        &self,
        grant: PodGrant<'q>,
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        budget: MetricBudget,
    ) -> Result<CpuView<'q>>
    where
        'a: 'q,
    {
        let reg = self.0.as_ref().ok_or(LinkError::Disabled)?;
        let mut pair = PeriodPair::default();
        let metrics = reg.read(grant, pool, window, budget, |kind, def, directory, row| {
            pair.observe(kind, def, directory);
            CpuReading::decode(kind, row).map(Some)
        })?;
        Ok(CpuView {
            metrics,
            conflicting_period_sources: pair.conflict,
        })
    }
}

// Prove a single CFS pair on this pin. Compare the actual canonical labels,
// including any unregistered dimensions (replica, job, cpu, container ID,
// etc.), without retaining or exporting them or relying on a fingerprint.
#[derive(Default)]
struct PeriodPair {
    periods: Option<SeriesId>,
    throttled: Option<SeriesId>,
    conflict: bool,
}

impl PeriodPair {
    fn observe(&mut self, kind: CpuCounter, def: &SeriesDef, directory: &ReplicaSeriesDirectory) {
        if self.conflict {
            return;
        }
        let (current, other) = match kind {
            CpuCounter::UsageSeconds => return,
            CpuCounter::CfsPeriods => (&mut self.periods, self.throttled),
            CpuCounter::CfsThrottledPeriods => (&mut self.throttled, self.periods),
        };
        if let Some(id) = *current {
            self.conflict = id != def.series_id;
            return;
        }
        *current = Some(def.series_id);
        let Some(peer) = other else { return };
        let mut expected = def.canonical_labels.iter().filter(|l| l.name != "__name__");
        let found = directory.visit_labels(peer, |name, value| {
            if name != "__name__" {
                self.conflict = !expected
                    .next()
                    .is_some_and(|l| l.name == name && l.value == value);
            }
            !self.conflict
        });
        self.conflict |= !found || expected.next().is_some();
    }
}

/// A single immutable result. Comparisons can only use rows from this grant,
/// directory and committed watermark. Raw samples remain available on gaps.
#[derive(Debug, PartialEq)]
pub struct CpuView<'a> {
    metrics: PodMetrics<'a, CpuCounter, CpuReading>,
    conflicting_period_sources: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CpuGap {
    Unbound,
    /// The binding has no matching placement for part of the interval.
    Uncovered,
    Missing,
    Stale,
    Invalid,
    Ambiguous,
    SeriesChanged,
    PlacementChanged,
    /// A visible decrease is evidence of a counter discontinuity only.
    Decreased,
    StartChanged,
    IncompatibleSources,
    UnalignedScrapes,
    ZeroPeriods,
    InconsistentPeriods,
}

pub type Evidence<T> = std::result::Result<T, CpuGap>;

/// Absolute differences at the two specified milliseconds. These are not
/// PromQL rate/increase estimates or evidence that a container restarted.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CpuDelta {
    pub interval: TimeRange,
    pub usage_seconds: Evidence<f64>,
    pub periods: Evidence<u64>,
    pub throttled_periods: Evidence<u64>,
    pub throttled_fraction: Evidence<f64>,
}

#[derive(Clone, Copy)]
struct Change<'a> {
    source_id: u32,
    rows: &'a [CpuSample],
    delta: f64,
}

impl<'a> CpuView<'a> {
    pub fn metrics(&self) -> &PodMetrics<'a, CpuCounter, CpuReading> {
        &self.metrics
    }

    /// Same exact instant semantics as PodMetrics, including separate HA
    /// copies. A committed stale winner is an explicit row, unlike a miss.
    pub fn at(&self, counter: CpuCounter, ts: i64) -> Result<&[CpuSample]> {
        self.metrics.at(counter, ts)
    }

    /// Check all observed rows between the requested endpoints, with no
    /// further reads or allocations. No assumption about unobserved scrapes.
    /// The fraction additionally requires one matching pair of CFS series
    /// in the read window and aligned scrape times throughout this interval.
    pub fn between(&self, from_ms: i64, to_ms: i64) -> Result<CpuDelta> {
        let interval = TimeRange {
            min_ts: from_ms,
            max_ts: to_ms,
        };
        if from_ms >= to_ms || !self.metrics.window.contains_range(interval) {
            return Err(LinkError::InvalidInput);
        }
        let usage = self.change(CpuCounter::UsageSeconds, interval);
        let periods = self.change(CpuCounter::CfsPeriods, interval);
        let throttled = self.change(CpuCounter::CfsThrottledPeriods, interval);
        Ok(CpuDelta {
            interval,
            usage_seconds: usage.map(|c| c.delta),
            // Both inputs and their nonnegative difference are exact integers.
            periods: periods.map(|c| c.delta as u64),
            throttled_periods: throttled.map(|c| c.delta as u64),
            throttled_fraction: self.fraction(periods, throttled),
        })
    }

    fn change(&self, counter: CpuCounter, interval: TimeRange) -> Evidence<Change<'_>> {
        let source = self
            .metrics
            .sources
            .iter()
            .find(|s| s.resource == counter)
            .ok_or(CpuGap::Unbound)?;
        if source
            .uncovered
            .iter()
            .any(|r| r.intersect(interval).is_some())
        {
            return Err(CpuGap::Uncovered);
        }
        let all = &source.samples;
        let begin = all.partition_point(|r| r.timestamp_ms < interval.min_ts);
        let end = all.partition_point(|r| r.timestamp_ms <= interval.max_ts);
        let rows = &all[begin..end];
        let first = rows.first().ok_or(CpuGap::Missing)?;
        if first.timestamp_ms != interval.min_ts
            || rows
                .last()
                .is_none_or(|r| r.timestamp_ms != interval.max_ts)
        {
            return Err(CpuGap::Missing);
        }
        if rows
            .windows(2)
            .any(|w| w[0].timestamp_ms == w[1].timestamp_ms)
        {
            return Err(CpuGap::Ambiguous);
        }
        let initial = first.value.number()?;
        let mut previous = initial;
        for row in rows {
            if row.placement != first.placement {
                return Err(CpuGap::PlacementChanged);
            }
            if row.series_id != first.series_id {
                return Err(CpuGap::SeriesChanged);
            }
            let current = row.value.number()?;
            let start = row.value.start_timestamp_ms;
            if start != 0 && start > row.timestamp_ms {
                return Err(CpuGap::Invalid);
            }
            if current < previous {
                return Err(CpuGap::Decreased);
            }
            if start != first.value.start_timestamp_ms {
                return Err(CpuGap::StartChanged);
            }
            previous = current;
        }
        Ok(Change {
            source_id: source.source_id,
            rows,
            delta: previous - initial,
        })
    }

    fn fraction(
        &self,
        periods: Evidence<Change<'_>>,
        throttled: Evidence<Change<'_>>,
    ) -> Evidence<f64> {
        let periods = periods?;
        let throttled = throttled?;
        if self.conflicting_period_sources || periods.source_id != throttled.source_id {
            return Err(CpuGap::IncompatibleSources);
        }
        let times = |row: &CpuSample| {
            (
                row.timestamp_ms,
                row.value.start_timestamp_ms,
                row.placement,
            )
        };
        if !periods
            .rows
            .iter()
            .map(times)
            .eq(throttled.rows.iter().map(times))
        {
            return Err(CpuGap::UnalignedScrapes);
        }
        if periods.delta == 0.0 {
            return Err(CpuGap::ZeroPeriods);
        }
        // Every throttled period is also a scheduling period. Checking only
        // the net difference would let a later scrape hide a bad subinterval.
        let mut previous_unthrottled = 0.0;
        for (p, t) in periods.rows.iter().zip(throttled.rows) {
            let unthrottled = p.value.number()? - t.value.number()?;
            if unthrottled < previous_unthrottled {
                return Err(CpuGap::InconsistentPeriods);
            }
            previous_unthrottled = unthrottled;
        }
        Ok(throttled.delta / periods.delta)
    }
}

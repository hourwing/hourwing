// SPDX-License-Identifier: Apache-2.0
//! Opt-in classic histograms per backend on one local tablet. Membership
//! cannot establish which Pod served a request. The estimate describes only
//! the observations between two actual scrapes of this producer. There is
//! no VIP attribution, Service rollup, reset correction or rate extrapolation.

#[path = "latency/batch.rs"]
mod batch;
#[path = "latency/compare.rs"]
mod compare;

pub use compare::LatencyComparison;

use super::{
    consistent_uids, history, metric_name, Budget, EntityError, EntityQuery, Error, Grant,
    Membership, Meter, Result, ServiceMetrics,
};
use hourwing_faultfs::Fs;
use hourwing_promql::aggregate::bucket_quantile;
use hourwing_tablet_contract::series::entity::{Entity, EntityScope};
use hourwing_tablet_contract::{
    Clock, OriginSeq, ReadWatermark, ReplicaSeriesDirectory, SampleValue, ScopeId, SeriesDef,
    SeriesId, TabletId, TabletRole, TimeRange,
};
use hourwing_tablet_store::PersistentTabletPool;
use serde::Serialize;
use std::io::{self, Write};
use std::net::SocketAddr;

pub const MAX_BUCKETS: usize = 64;

/// The host independently registers a complete cumulative histogram in
/// seconds, including the exact spelling of every le and the final +Inf.
/// counter_run is a dedicated label identifying one producer incarnation.
/// The host must rotate it on resets, even when the Pod UID is unchanged.
/// When starts are uniformly absent, continuity relies on this attestation.
pub struct LatencyLink<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub metric: &'a str,
    pub service_uid: &'a str,
    pub pod_uid: &'a str,
    pub counter_run: &'a str,
    pub buckets: &'a [Bucket<'a>],
    /// Every scheduled scrape in the request must be present in every bucket.
    pub period_ms: i64,
    pub phase_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Bucket<'a> {
    pub le: &'a str,
    pub series_id: SeriesId,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct LatencyReport<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub tablet: TabletId,
    /// None if membership did not authorize a storage read.
    pub watermark: Option<ReadWatermark>,
    pub service: &'a str,
    pub tcp_vip: SocketAddr,
    pub service_uid: &'a str,
    pub pod_uid: &'a str,
    pub metric: &'a str,
    pub from_ms: i64,
    pub until_ms: i64,
    pub period_ms: i64,
    pub phase_ms: i64,
    pub buckets: Vec<BucketEvidence<'a>>,
    pub observation: Observation,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct BucketEvidence<'a> {
    #[serde(flatten)]
    pub bucket: Bucket<'a>,
    pub samples: Vec<Reading>,
    /// Present for all buckets together, only after validating every scrape.
    pub delta: Option<u64>,
    #[serde(skip)]
    upper: f64,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct Reading {
    pub timestamp_ms: i64,
    pub start_timestamp_ms: i64,
    pub origin: OriginSeq,
    pub value: Value,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Value {
    Float(f64),
    Stale,
    NonFiniteBits(u64),
    NativeHistogram,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Observation {
    Gap {
        reason: Gap,
    },
    Interval {
        first_ms: i64,
        last_ms: i64,
        count: u64,
        quantile: Quantile,
    },
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Gap {
    UnprovenMembership,
    MixedSeries,
    SourceMismatch,
    MissingBucket,
    MissingScrape,
    Unaligned,
    InsufficientSamples,
    Stale,
    InvalidCount,
    InvalidStart,
    StartMismatch,
    Reset,
    NonCumulative,
    NonCumulativeDelta,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Quantile {
    Estimated {
        p99_seconds: f64,
    },
    ZeroObservations,
    /// The 99th percentile lies beyond the largest finite boundary.
    UnboundedTail,
    InsufficientPrecision,
}

impl<'a> LatencyLink<'a> {
    pub(super) fn register(
        &self,
        grant: &Grant<'_>,
        meter: &mut Meter,
    ) -> Result<Vec<BucketEvidence<'a>>> {
        if self.owner != grant.owner
            || self.tablet != grant.tablet
            || self.metric != grant.metric
            || grant
                .generations
                .get(self.service_uid)
                .is_none_or(|pods| !pods.contains(self.pod_uid))
        {
            return Err(Error::Forbidden);
        }
        if !metric_name(self.metric)
            || self
                .metric
                .strip_suffix("_seconds_bucket")
                .is_none_or(str::is_empty)
            || self.service_uid.trim().is_empty()
            || self.pod_uid.trim().is_empty()
            || self.counter_run.trim().is_empty()
            || !(1..=86_400_000).contains(&self.period_ms)
            || !(0..self.period_ms).contains(&self.phase_ms)
            || self.buckets.len() < 2
        {
            return Err(Error::InvalidInput);
        }
        if self.buckets.len() > MAX_BUCKETS {
            return Err(Error::Budget);
        }
        let mut evidence = Vec::new();
        meter.reserve(&mut evidence, self.buckets.len())?;
        let mut previous = -1.0;
        for (i, &bucket) in self.buckets.iter().enumerate() {
            if SeriesId::try_from_raw(bucket.series_id.0).is_err()
                || self.buckets[..i]
                    .iter()
                    .any(|b| b.series_id == bucket.series_id)
                || bucket.le.len() > 64
            {
                return Err(Error::InvalidInput);
            }
            let upper = if i + 1 == self.buckets.len() {
                if bucket.le != "+Inf" {
                    return Err(Error::InvalidInput);
                }
                f64::INFINITY
            } else {
                let n: f64 = bucket.le.parse().map_err(|_| Error::InvalidInput)?;
                if !n.is_finite() || n.is_sign_negative() || n <= previous {
                    return Err(Error::InvalidInput);
                }
                n
            };
            previous = upper;
            evidence.push(BucketEvidence {
                bucket,
                upper,
                samples: Vec::new(),
                delta: None,
            });
        }
        Ok(evidence)
    }

    pub(super) fn report(
        &self,
        grant: &Grant<'a>,
        from_ms: i64,
        until_ms: i64,
        buckets: Vec<BucketEvidence<'a>>,
    ) -> Result<LatencyReport<'a>> {
        Ok(LatencyReport {
            scope: grant.owner.scope,
            cluster: grant.owner.cluster.ok_or(Error::InvalidInput)?,
            namespace: grant.owner.namespace,
            tablet: grant.tablet,
            service: grant.service,
            tcp_vip: grant.tcp_vip,
            service_uid: self.service_uid,
            pod_uid: self.pod_uid,
            metric: self.metric,
            from_ms,
            until_ms,
            period_ms: self.period_ms,
            phase_ms: self.phase_ms,
            watermark: None,
            buckets,
            observation: Observation::Gap {
                reason: Gap::UnprovenMembership,
            },
        })
    }
}

impl ServiceMetrics<'_> {
    /// Only the half-open time bounds come from the caller. Preflight the
    /// entire grant even if the requested member is one of several backends.
    /// An unknown interval or membership boundary prevents the pin entirely.
    /// One Budget covers all buckets, including stale and unregistered
    /// winners. Selection and result memory follow the scalar Meter split.
    pub fn read_latency<'q, F: Fs, C: Clock>(
        &self,
        link: &LatencyLink<'q>,
        grant: &Grant<'q>,
        pool: &PersistentTabletPool<F, C>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
    ) -> Result<LatencyReport<'q>> {
        let mut meter = Meter::new(budget);
        let buckets = link.register(grant, &mut meter)?;
        let plan = self.plan(grant, from_ms, until_ms, budget, &meter)?;
        let mut report = link.report(grant, from_ms, until_ms, buckets)?;
        report.scan(self, pool, &plan, link.counter_run, &mut None, &mut meter)?;
        check_output(&report, budget, &meter)?;
        Ok(report)
    }
}

impl LatencyReport<'_> {
    pub(super) fn scan<F: Fs, C: Clock>(
        &mut self,
        source: &ServiceMetrics<'_>,
        pool: &PersistentTabletPool<F, C>,
        plan: &[history::Segment<'_>],
        counter_run: &str,
        shared: &mut Option<ReadWatermark>,
        meter: &mut Meter,
    ) -> Result<()> {
        // A comparison may clip one certified segment at its split. The
        // entire report must still lie inside a single membership set.
        let backend = match plan {
            [history::Segment {
                membership: Membership::Known(set),
                from_ms,
                until_ms,
            }] if *from_ms <= self.from_ms
                && self.until_ms <= *until_ms
                && set.service_uid == self.service_uid =>
            {
                set.backends.iter().find(|b| b.pod_uid == self.pod_uid)
            }
            _ => None,
        };
        let Some(&backend) = backend else {
            return Ok(());
        };
        meter.remaining()?;
        let range =
            TimeRange::half_open(self.from_ms, self.until_ms).map_err(|_| Error::InvalidInput)?;
        // Capture the committed fence lazily. Unproven members never touch
        // storage, and all pins on this immutable pool use the same cut.
        let watermark = if let Some(watermark) = *shared {
            watermark
        } else {
            let fence = pool
                .tablet_fence_state(self.tablet)
                .map_err(|_| Error::Unavailable)?;
            if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
                return Err(Error::Unavailable);
            }
            let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
            *shared = Some(watermark);
            watermark
        };
        self.watermark = Some(watermark);
        let (directory, _) = pool
            .tablet_directory_with_gen(self.tablet)
            .map_err(|_| Error::Unavailable)?;
        let view = pool
            .open_selected_read_view(self.tablet, self.scope, watermark, &[range])
            .map_err(|_| Error::Unavailable)?;
        // One pin for all buckets. Filtering by le, run or replica here
        // would hide a second source or a schema change between scrapes.
        let query = EntityQuery {
            entity: Entity::Pod(backend.pod_uid),
            metric: self.metric,
            labels: &[],
            max_bytes: meter.workspace,
        };
        let mut reference = None;
        let mut gap = None;
        meter.remaining()?;
        view.visit_entity_series(&source.paths, query, |path, def, row| {
            meter.remaining()?;
            meter.points = meter.points.checked_sub(1).ok_or(EntityError::Budget)?;
            if path.owner != source.owner
                || def.scope_id != self.scope
                || path.pod_uid != backend.pod_uid
                || path.pod != backend.pod
                || path.instance.parse::<SocketAddr>() != Ok(backend.instance)
                || !consistent_uids(path, self.service_uid, def)
            {
                return Err(EntityError::ScopeMismatch);
            }
            if row.series_id != def.series_id
                || !row.origin.is_visible_at(watermark)
                || !(range.min_ts..=range.max_ts).contains(&row.timestamp_ms)
                || row.timestamp_ms < path.from_ms
                || path.until_ms.is_some_and(|end| row.timestamp_ms >= end)
            {
                return Err(EntityError::AmbiguousHistory);
            }
            let Some(bucket) = self
                .buckets
                .iter_mut()
                .find(|b| b.bucket.series_id == row.series_id)
            else {
                gap.get_or_insert(Gap::MixedSeries);
                return Ok(());
            };
            if bucket.samples.is_empty() {
                if !matches_source(def, self.service, counter_run, bucket.bucket.le) {
                    gap.get_or_insert(Gap::SourceMismatch);
                    return Ok(());
                }
                let id = *reference.get_or_insert(def.series_id);
                if !same_labels(directory, id, def) {
                    gap.get_or_insert(Gap::SourceMismatch);
                }
            }
            let value = match row.value {
                SampleValue::Float(v) if v.to_bits() == hourwing_promql::STALE_NAN => Value::Stale,
                SampleValue::Histogram(h) if h.is_stale() => Value::Stale,
                SampleValue::Float(v) if v.is_finite() => Value::Float(v),
                SampleValue::Float(v) => Value::NonFiniteBits(v.to_bits()),
                SampleValue::Histogram(_) => Value::NativeHistogram,
            };
            // A stale winner can also be an extra, off-schedule point.
            if matches!(value, Value::Stale) {
                gap.get_or_insert(Gap::Stale);
            }
            let samples = &mut bucket.samples;
            if samples.len() == samples.capacity() {
                let extra = samples.len().max(1);
                meter.reserve(samples, extra)?;
            }
            samples.push(Reading {
                timestamp_ms: row.timestamp_ms,
                start_timestamp_ms: row.start_timestamp_ms,
                origin: row.origin,
                value,
            });
            Ok(())
        })?;
        meter.remaining()?;
        self.observation = if let Some(reason) = gap {
            Observation::Gap { reason }
        } else if let Err(reason) = self.validate_scrapes() {
            Observation::Gap { reason }
        } else {
            self.interval(meter)?
        };
        Ok(())
    }

    // The selected reader emits committed LWW winners ordered by sample
    // time per series. Check both edges of the requested schedule, so a
    // scrape missing in *all* buckets cannot silently shorten the interval.
    fn validate_scrapes(&self) -> std::result::Result<(), Gap> {
        if self.buckets.iter().any(|b| b.samples.is_empty()) {
            return Err(Gap::MissingBucket);
        }
        let reference = &self.buckets[0].samples;
        if self
            .buckets
            .iter()
            .any(|b| b.samples.len() != reference.len())
        {
            return Err(Gap::MissingScrape);
        }
        let first = &reference[0];
        let last = &reference[reference.len() - 1];
        if first.timestamp_ms - self.from_ms >= self.period_ms
            || self.until_ms - last.timestamp_ms > self.period_ms
        {
            return Err(Gap::MissingScrape);
        }
        for (i, sample) in reference.iter().enumerate() {
            let ms = sample.timestamp_ms;
            if ms.rem_euclid(self.period_ms) != self.phase_ms {
                return Err(Gap::Unaligned);
            }
            if i > 0 && ms - reference[i - 1].timestamp_ms != self.period_ms {
                return Err(Gap::MissingScrape);
            }
            let (mut lower_count, mut lower_delta) = (0, 0);
            for bucket in &self.buckets {
                let row = &bucket.samples[i];
                if row.timestamp_ms != ms {
                    return Err(Gap::Unaligned);
                }
                let count = row.count()?;
                if row.start_timestamp_ms != 0 && row.start_timestamp_ms > ms {
                    return Err(Gap::InvalidStart);
                }
                if row.start_timestamp_ms != first.start_timestamp_ms {
                    return Err(Gap::StartMismatch);
                }
                if count < lower_count {
                    return Err(Gap::NonCumulative);
                }
                lower_count = count;
                if i > 0 {
                    let prior = bucket.samples[i - 1].count()?;
                    let delta = count.checked_sub(prior).ok_or(Gap::Reset)?;
                    if delta < lower_delta {
                        return Err(Gap::NonCumulativeDelta);
                    }
                    lower_delta = delta;
                }
            }
        }
        if reference.len() < 2 {
            return Err(Gap::InsufficientSamples);
        }
        Ok(())
    }

    fn interval(&mut self, meter: &mut Meter) -> Result<Observation> {
        let mut changes = Vec::new();
        meter.reserve(&mut changes, self.buckets.len())?;
        let last = self.buckets[0].samples.len() - 1;
        for bucket in &mut self.buckets {
            let start = bucket.samples[0].count().map_err(|_| Error::InvalidInput)?;
            let end = bucket.samples[last]
                .count()
                .map_err(|_| Error::InvalidInput)?;
            let delta = end - start;
            bucket.delta = Some(delta);
            changes.push((bucket.upper, delta as f64));
        }
        let count = changes[changes.len() - 1].1 as u64;
        let finite = changes[changes.len() - 2].1 as u64;
        let quantile = if count == 0 {
            Quantile::ZeroObservations
        } else if 100 * finite < 99 * count {
            // The helper would return the preceding boundary here.
            Quantile::UnboundedTail
        } else if changes.windows(2).any(|pair| {
            let (a, b) = (pair[0].1, pair[1].1);
            a != b && (b - a) / (a + b) < 1e-12
        }) {
            // Avoid the helper's small-difference repair swallowing a
            // genuine integer change in a very large histogram.
            Quantile::InsufficientPrecision
        } else {
            let p99_seconds = bucket_quantile(0.99, changes);
            if !p99_seconds.is_finite() {
                return Err(Error::InvalidInput);
            }
            Quantile::Estimated { p99_seconds }
        };
        let samples = &self.buckets[0].samples;
        Ok(Observation::Interval {
            first_ms: samples[0].timestamp_ms,
            last_ms: samples[last].timestamp_ms,
            count,
            quantile,
        })
    }
}

impl Reading {
    fn count(&self) -> std::result::Result<u64, Gap> {
        match self.value {
            Value::Float(v) if (0.0..9_007_199_254_740_992.0).contains(&v) && v.fract() == 0.0 => {
                Ok(v as u64)
            }
            Value::Stale => Err(Gap::Stale),
            _ => Err(Gap::InvalidCount),
        }
    }
}

// EntityQuery and consistent_uids check the values of every UID alias.
// In addition require explicit evidence of both identities and the run.
fn matches_source(def: &SeriesDef, service: &str, counter_run: &str, le: &str) -> bool {
    let (mut pod, mut svc, mut run, mut bound) = (false, false, false, false);
    for label in &def.canonical_labels {
        match label.name.as_str() {
            "uid" | "pod_uid" | "k8s_pod_uid" | "k8s.pod.uid" => pod = true,
            "service_uid" | "k8s_service_uid" | "k8s.service.uid" => svc = true,
            "service" | "k8s_service_name" | "k8s.service.name" if label.value != service => {
                return false
            }
            "counter_run" => run = label.value == counter_run,
            "le" => bound = label.value == le,
            _ => {}
        }
    }
    pod && svc && run && bound
}

// Compare canonical labels without copying or exporting private dimensions.
fn same_labels(directory: &ReplicaSeriesDirectory, reference: SeriesId, def: &SeriesDef) -> bool {
    let mut labels = def
        .canonical_labels
        .iter()
        .filter(|l| l.name != "le")
        .map(|l| (l.name.as_str(), l.value.as_str()));
    let mut equal = true;
    let found = directory.visit_labels(reference, |key, value| {
        if key != "le" {
            equal = labels.next() == Some((key, value));
        }
        equal
    });
    found && equal && labels.next().is_none()
}

// Charge borrowed and escaped text, including the complete array framing
// for a batch. Never expose a prefix on a late timeout or exhausted limit.
pub(super) fn check_output(report: &impl Serialize, budget: Budget, meter: &Meter) -> Result<()> {
    serde_json::to_writer(
        OutputLimit {
            left: budget.max_bytes.min(Budget::MAX.max_bytes),
            meter,
        },
        report,
    )
    .map_err(|_| Error::Budget)?;
    meter.remaining()?;
    Ok(())
}

struct OutputLimit<'a> {
    left: usize,
    meter: &'a Meter,
}

impl Write for OutputLimit<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.meter.remaining().is_err() || buf.len() > self.left {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.left -= buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

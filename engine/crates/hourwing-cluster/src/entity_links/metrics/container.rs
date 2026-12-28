// SPDX-License-Identifier: Apache-2.0
//! Opt-in Pod working set, memory limit and restart evidence. A comparison
//! borrows observations from one authorized read. There is no lookback,
//! interpolation, inferred restart time or attribution of an OOM.

use super::{
    Clock, EntityHistory, EntityScope, Fs, LinkError, MetricBinding, MetricBudget, MetricSample,
    PersistentTabletPool, PodGrant, PodMetrics, Registration, ReplicaSeriesDirectory, Resource,
    Result, SampleValue, SeriesDef, SeriesId, TimeRange, TimedSample,
};

pub type ContainerSample = MetricSample<ContainerReading>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContainerReading {
    /// Original writer value. Zero means unspecified.
    pub start_timestamp_ms: i64,
    pub amount: ContainerAmount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContainerAmount {
    Bytes(u64),
    Restarts(u64),
    Stale,
    /// Original bits, including ordinary NaNs and inexact counts.
    InvalidFloat(u64),
}

impl ContainerReading {
    fn decode(resource: Resource, row: &TimedSample) -> Result<Self> {
        let amount = match &row.value {
            SampleValue::Histogram(h) if h.is_stale() => ContainerAmount::Stale,
            SampleValue::Histogram(_) => return Err(LinkError::Unavailable),
            SampleValue::Float(v) if v.to_bits() == hourwing_promql::STALE_NAN => {
                ContainerAmount::Stale
            }
            // Only exact, nonnegative whole bytes and counts. This also
            // excludes large integer sentinels used for unbounded limits.
            SampleValue::Float(v) if *v >= 0.0 && *v < (1_u64 << 53) as f64 && v.fract() == 0.0 => {
                match resource {
                    Resource::RestartsTotal => ContainerAmount::Restarts(*v as u64),
                    Resource::WorkingSetBytes | Resource::MemoryLimitBytes => {
                        ContainerAmount::Bytes(*v as u64)
                    }
                }
            }
            SampleValue::Float(v) => ContainerAmount::InvalidFloat(v.to_bits()),
        };
        Ok(Self {
            start_timestamp_ms: row.start_timestamp_ms,
            amount,
        })
    }
}

#[derive(Default)]
pub struct ContainerLinks<'a>(Option<Registration<'a>>);

impl<'a> ContainerLinks<'a> {
    /// The trusted issuer declares one source and unit per resource, including
    /// for custom metrics. A multi-resource KSM gauge needs both dimensions
    /// pinned at registration. Only the supported gauges and counter are
    /// accepted from the standard cAdvisor and KSM families below.
    pub fn for_pods(
        owner: EntityScope<'a>,
        history: &'a EntityHistory,
        bindings: &'a [MetricBinding<'a>],
    ) -> Result<Self> {
        let registration = Registration::new(owner, history, bindings)?;
        for b in bindings {
            let compatible = match b.metric {
                "container_memory_working_set_bytes" => b.resource == Resource::WorkingSetBytes,
                "kube_pod_container_resource_limits" => {
                    b.resource == Resource::MemoryLimitBytes
                        && b.labels.contains(&("resource", "memory"))
                        && b.labels.contains(&("unit", "byte"))
                }
                "container_spec_memory_limit_bytes"
                | "kube_pod_container_resource_limits_memory_bytes" => {
                    b.resource == Resource::MemoryLimitBytes
                }
                "kube_pod_container_status_restarts_total" => b.resource == Resource::RestartsTotal,
                name => ![
                    "container_cpu_",
                    "container_memory_",
                    "container_spec_memory_",
                    "kube_pod_container_resource_",
                    "kube_pod_container_status_",
                ]
                .iter()
                .any(|&prefix| name.starts_with(prefix)),
            };
            if !compatible || !b.labels.iter().all(|&(k, v)| dimension(b.resource, k, v)) {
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
    ) -> Result<ContainerView<'q>>
    where
        'a: 'q,
    {
        let reg = self.0.as_ref().ok_or(LinkError::Disabled)?;
        let mut series = SeriesCheck::default();
        let metrics = reg.read(grant, pool, window, budget, |kind, def, directory, row| {
            series.observe(grant, kind, def, directory)?;
            ContainerReading::decode(kind, row).map(Some)
        })?;
        Ok(ContainerView {
            metrics,
            memory_gap: series.memory_gap,
        })
    }
}

fn dimension(resource: Resource, key: &str, value: &str) -> bool {
    match (resource, key) {
        (Resource::RestartsTotal, "unit") => matches!(value, "count" | "restarts"),
        (Resource::RestartsTotal, "resource") => value == "restarts",
        (_, "unit") => matches!(value, "byte" | "bytes"),
        (_, "resource") => value == "memory",
        _ => true,
    }
}

// EntityHistory resolves the Pod UID at observation time, including a series
// with just the scoped Pod name. Registration also checks the placement UIDs.
// Secondary names and dimensions cannot override those exact selectors.
fn verify_series<'a>(
    grant: PodGrant<'_>,
    kind: Resource,
    def: &'a SeriesDef,
) -> Result<Identity<'a>> {
    let mut identity = Identity::default();
    // Extra ownership aliases must be backed by a label that Registration
    // checks against the actual placement. An alias alone cannot prove it.
    let has = |key: &str, value: &str| {
        def.canonical_labels
            .iter()
            .any(|l| l.name == key && l.value == value)
    };
    for label in &def.canonical_labels {
        let (key, value) = (label.name.as_str(), label.value.as_str());
        let agrees = match key {
            "container_name" | "container.name" | "k8s_container_name" | "k8s.container.name" => {
                value == grant.container
            }
            "k8s_cluster_name" | "k8s.cluster.name" => Some(value) == grant.owner.cluster,
            "k8s_namespace_name" | "k8s.namespace.name" => value == grant.owner.namespace,
            "pod_name" | "k8s_pod_name" | "k8s.pod.name" => has("pod", value),
            "k8s_node_uid" | "k8s.node.uid" => has("node_uid", value),
            "k8s_deployment_uid" | "k8s.deployment.uid" => has("deployment_uid", value),
            "k8s_replicaset_uid" | "k8s.replicaset.uid" => {
                has("replicaset_uid", value) || has("replica_set_uid", value)
            }
            _ => dimension(kind, key, value),
        };
        if !agrees || !identity.agrees(key, value) {
            return Err(LinkError::Unknown);
        }
    }
    Ok(identity)
}

// Different collectors need not have the same job, metric, UID spelling or
// exporter-specific labels. Compare additional explicit instance claims when
// present on both sides, without retaining any private labels or fingerprints.
#[derive(Default)]
struct Identity<'a> {
    runtime: Option<&'a str>,
    cgroup: Option<&'a str>,
    replica: Option<&'a str>,
}

impl<'a> Identity<'a> {
    fn agrees(&mut self, name: &str, value: &'a str) -> bool {
        let field = match name {
            "container_id" | "container.id" | "k8s_container_id" | "k8s.container.id" => {
                &mut self.runtime
            }
            "id" => &mut self.cgroup,
            "replica" | "prometheus_replica" | "__replica__" => &mut self.replica,
            _ => return true,
        };
        field
            .replace(value)
            .is_none_or(|previous| previous == value)
    }
}

#[derive(Default)]
struct SeriesCheck {
    last: Option<SeriesId>,
    working: Option<SeriesId>,
    limit: Option<SeriesId>,
    memory_gap: Option<ContainerGap>,
}

impl SeriesCheck {
    fn observe(
        &mut self,
        grant: PodGrant<'_>,
        kind: Resource,
        def: &SeriesDef,
        directory: &ReplicaSeriesDirectory,
    ) -> Result<()> {
        // The directory and its definitions are immutable on this pin.
        if self.last.replace(def.series_id) == Some(def.series_id) {
            return Ok(());
        }
        let mut identity = verify_series(grant, kind, def)?;
        if self.memory_gap == Some(ContainerGap::Ambiguous) {
            return Ok(());
        }
        let (current, other) = match kind {
            Resource::RestartsTotal => return Ok(()),
            Resource::WorkingSetBytes => (&mut self.working, self.limit),
            Resource::MemoryLimitBytes => (&mut self.limit, self.working),
        };
        if let Some(id) = *current {
            // A staggered HA copy must not become the unique winner just
            // because the other scraper missed this particular millisecond.
            if id != def.series_id {
                self.memory_gap = Some(ContainerGap::Ambiguous);
            }
            return Ok(());
        }
        *current = Some(def.series_id);
        if let Some(peer) = other {
            let found = directory.visit_labels(peer, |name, value| {
                if !identity.agrees(name, value) {
                    self.memory_gap = Some(ContainerGap::IdentityConflict);
                    return false;
                }
                true
            });
            if !found {
                return Err(LinkError::Unavailable);
            }
        }
        Ok(())
    }
}

/// Raw samples and placement gaps are available even when a comparison fails.
#[derive(Debug, PartialEq)]
pub struct ContainerView<'a> {
    metrics: PodMetrics<'a, Resource, ContainerReading>,
    memory_gap: Option<ContainerGap>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContainerGap {
    Unbound,
    Uncovered,
    Missing,
    Ambiguous,
    IdentityConflict,
    Stale,
    Invalid,
    /// A zero (possibly unlimited) limit is never a denominator.
    ZeroLimit,
    PlacementChanged,
    SeriesChanged,
    StartChanged,
    /// Observed counter discontinuity, without inferring a restart.
    Decreased,
}

pub type Evidence<T> = std::result::Result<T, ContainerGap>;

/// All observations in the requested interval, including invalid readings.
/// Coverage concerns placement only and does not imply a scrape cadence.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Observations<'a> {
    pub source_id: u32,
    pub metric: &'a str,
    pub covered: bool,
    pub samples: &'a [ContainerSample],
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MemoryAt<'a> {
    pub timestamp_ms: i64,
    /// None denotes an unregistered resource. An empty slice is a missing point.
    pub working_set: Option<Observations<'a>>,
    pub limit: Option<Observations<'a>>,
    /// Working set / positive limit. Values above one are retained.
    pub fraction: Evidence<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RestartChange<'a> {
    pub interval: TimeRange,
    pub counter: Option<Observations<'a>>,
    /// Difference of observed totals, without extrapolation or reset repair.
    pub observed_delta: Evidence<u64>,
}

impl<'a> ContainerView<'a> {
    pub fn metrics(&self) -> &PodMetrics<'a, Resource, ContainerReading> {
        &self.metrics
    }

    pub fn at(&self, resource: Resource, ts: i64) -> Result<&[ContainerSample]> {
        self.metrics.at(resource, ts)
    }

    fn observations(&self, resource: Resource, interval: TimeRange) -> Option<Observations<'_>> {
        let source = self
            .metrics
            .sources
            .iter()
            .find(|s| s.resource == resource)?;
        let all = &source.samples;
        let begin = all.partition_point(|p| p.timestamp_ms < interval.min_ts);
        let end = all.partition_point(|p| p.timestamp_ms <= interval.max_ts);
        Some(Observations {
            source_id: source.source_id,
            metric: source.metric,
            covered: !source
                .uncovered
                .iter()
                .any(|r| r.intersect(interval).is_some()),
            samples: &all[begin..end],
        })
    }

    /// Exact millisecond only. Each side must have a single observed series
    /// in this read window, even if replicas alternate rather than overlap.
    pub fn memory_at(&self, timestamp_ms: i64) -> Result<MemoryAt<'_>> {
        let instant = TimeRange {
            min_ts: timestamp_ms,
            max_ts: timestamp_ms,
        };
        if !self.metrics.window.contains_range(instant) {
            return Err(LinkError::InvalidInput);
        }
        let working_set = self.observations(Resource::WorkingSetBytes, instant);
        let limit = self.observations(Resource::MemoryLimitBytes, instant);
        Ok(MemoryAt {
            timestamp_ms,
            working_set,
            limit,
            fraction: self.fraction(working_set, limit),
        })
    }

    fn fraction(
        &self,
        working_set: Option<Observations<'_>>,
        limit: Option<Observations<'_>>,
    ) -> Evidence<f64> {
        let working = unique(working_set)?;
        let limit = unique(limit)?;
        if let Some(gap) = self.memory_gap {
            return Err(gap);
        }
        if working.placement != limit.placement {
            return Err(ContainerGap::PlacementChanged);
        }
        let bytes = amount(working)?;
        let bound = amount(limit)?;
        if bound == 0 {
            return Err(ContainerGap::ZeroLimit);
        }
        Ok(bytes as f64 / bound as f64)
    }

    /// Both endpoints are required. Inspect every committed observation in
    /// the closed interval, with no assumption about unobserved scrapes.
    pub fn restarts_between(&self, from_ms: i64, to_ms: i64) -> Result<RestartChange<'_>> {
        let interval = TimeRange {
            min_ts: from_ms,
            max_ts: to_ms,
        };
        if from_ms >= to_ms || !self.metrics.window.contains_range(interval) {
            return Err(LinkError::InvalidInput);
        }
        let counter = self.observations(Resource::RestartsTotal, interval);
        Ok(RestartChange {
            interval,
            counter,
            observed_delta: restart_delta(counter, interval),
        })
    }
}

fn covered(observations: Option<Observations<'_>>) -> Evidence<&[ContainerSample]> {
    let rows = observations.ok_or(ContainerGap::Unbound)?;
    if !rows.covered {
        return Err(ContainerGap::Uncovered);
    }
    Ok(rows.samples)
}

fn unique(observations: Option<Observations<'_>>) -> Evidence<&ContainerSample> {
    match covered(observations)? {
        [] => Err(ContainerGap::Missing),
        [row] => Ok(row),
        _ => Err(ContainerGap::Ambiguous),
    }
}

fn amount(row: &ContainerSample) -> Evidence<u64> {
    let start = row.value.start_timestamp_ms;
    if start != 0 && start > row.timestamp_ms {
        return Err(ContainerGap::Invalid);
    }
    match row.value.amount {
        ContainerAmount::Bytes(n) | ContainerAmount::Restarts(n) => Ok(n),
        ContainerAmount::Stale => Err(ContainerGap::Stale),
        ContainerAmount::InvalidFloat(_) => Err(ContainerGap::Invalid),
    }
}

fn restart_delta(counter: Option<Observations<'_>>, interval: TimeRange) -> Evidence<u64> {
    let rows = covered(counter)?;
    let first = rows.first().ok_or(ContainerGap::Missing)?;
    if first.timestamp_ms != interval.min_ts
        || rows
            .last()
            .is_none_or(|r| r.timestamp_ms != interval.max_ts)
    {
        return Err(ContainerGap::Missing);
    }
    if rows
        .windows(2)
        .any(|w| w[0].timestamp_ms == w[1].timestamp_ms)
    {
        return Err(ContainerGap::Ambiguous);
    }
    let initial = amount(first)?;
    let mut previous = initial;
    for row in &rows[1..] {
        if row.placement != first.placement {
            return Err(ContainerGap::PlacementChanged);
        }
        if row.series_id != first.series_id {
            return Err(ContainerGap::SeriesChanged);
        }
        let current = amount(row)?;
        if current < previous {
            return Err(ContainerGap::Decreased);
        }
        if row.value.start_timestamp_ms != first.value.start_timestamp_ms {
            return Err(ContainerGap::StartChanged);
        }
        previous = current;
    }
    Ok(previous - initial)
}

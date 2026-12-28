// SPDX-License-Identifier: Apache-2.0
//! Local, opt-in diagnosis of containers in one Pod. The issuer registers
//! six exact bindings against one history and supplies fresh authority for
//! each binding and container on every read. No join by Pod name, address
//! or ID suffix.

mod batch;
mod compare;

pub use compare::DiagnosticComparison;

use super::container::{ContainerGap, ContainerLinks, ContainerReading, ContainerView, MemoryAt};
use super::cpu::{CpuBinding, CpuCounter, CpuDelta, CpuGap, CpuLinks, CpuReading, CpuView};
use super::{
    identifier, Clock, EntityHistory, EntityScope, Fs, LinkBudget, LinkError, MetricBinding,
    MetricBudget, PersistentTabletPool, PodGrant, PodMetrics, ReadWatermark, Registration,
    ReplicaSeriesDirectory, Resource, Result, SeriesId, TabletRole, TimeRange,
};
use std::mem::size_of;
use std::time::{Duration, Instant};

/// Issued by the host for one registered metric. A source may supply several
/// metrics, each with a different policy. Never accept these from selectors.
#[derive(Clone, Copy)]
pub struct SourceGrant<'a> {
    pub source_id: u32,
    pub metric: &'a str,
    pub grant: PodGrant<'a>,
}

pub struct DiagnosticLinks<'a> {
    cpu: CpuLinks<'a>,
    container: ContainerLinks<'a>,
    cpu_plan: Registration<'a, CpuCounter>,
    container_plan: Registration<'a>,
}

/// Reasons to withhold a continuous CPU comparison across the entire window.
/// Individual missing points and unusable ratios are also marked in CpuDelta.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiagnosticGap {
    UnconfirmedIdentity,
    IdentityConflict,
    PlacementChanged,
    Restarted,
    RestartCounter(ContainerGap),
    CpuCounter(CpuCounter, CpuGap),
}

/// Raw observations stay available even on a discontinuity. The CPU comparison
/// requires the same explicit runtime ID on CPU and working-set observations.
/// A logical limit or restart series may omit that ID. If supplied it must agree.
#[derive(Debug, PartialEq)]
pub struct DiagnosticView<'a> {
    cpu: CpuView<'a>,
    container: ContainerView<'a>,
    /// Identity and placement failures take precedence here. Always consult
    /// the independent restart evidence, including on an instance change.
    pub cpu_delta: std::result::Result<CpuDelta, DiagnosticGap>,
    /// Observed change of the logical Pod container's restart counter.
    pub restart_delta: super::container::Evidence<u64>,
}

impl<'a> DiagnosticView<'a> {
    pub fn cpu(&self) -> &PodMetrics<'a, CpuCounter, CpuReading> {
        self.cpu.metrics()
    }

    pub fn container(&self) -> &PodMetrics<'a, Resource, ContainerReading> {
        self.container.metrics()
    }

    /// Exact first and last milliseconds, in order. Includes the individual
    /// working set and limit witnesses even when a ratio is unavailable.
    pub fn memory(&self) -> Result<[MemoryAt<'_>; 2]> {
        let window = self.container().window;
        Ok([
            self.container.memory_at(window.min_ts)?,
            self.container.memory_at(window.max_ts)?,
        ])
    }
}

impl<'a> DiagnosticLinks<'a> {
    /// Use the original unit and selector checks. Require the complete set
    /// so removing a registration cannot silently weaken a diagnosis.
    pub fn for_pods(
        owner: EntityScope<'a>,
        history: &'a EntityHistory,
        cpu: &'a [CpuBinding<'a>],
        container: &'a [MetricBinding<'a>],
    ) -> Result<Self> {
        let cpu_links = CpuLinks::for_pods(owner, history, cpu)?;
        let container_links = ContainerLinks::for_pods(owner, history, container)?;
        if cpu.len() != 3 || container.len() != 3 {
            return Err(LinkError::Unbound);
        }
        if cpu
            .iter()
            .any(|c| container.iter().any(|m| m.metric == c.metric))
        {
            return Err(LinkError::InvalidInput);
        }
        Ok(Self {
            cpu: cpu_links,
            container: container_links,
            cpu_plan: Registration {
                owner,
                history,
                bindings: cpu,
            },
            container_plan: Registration {
                owner,
                history,
                bindings: container,
            },
        })
    }

    fn authorize<'q>(&self, grants: &[SourceGrant<'q>], window: TimeRange) -> Result<PodGrant<'q>> {
        let mut keys = self
            .cpu_plan
            .bindings
            .iter()
            .map(|b| (b.source_id, b.metric))
            .chain(
                self.container_plan
                    .bindings
                    .iter()
                    .map(|b| (b.source_id, b.metric)),
            );
        // Six distinct metric names: requiring each key exactly once also
        // rejects a duplicate grant substituted for a revoked one.
        if grants.len() != 6
            || !keys.all(|key| grants.iter().any(|g| (g.source_id, g.metric) == key))
        {
            return Err(LinkError::Forbidden);
        }
        let subject = grants[0].grant;
        for source in grants {
            let g = source.grant;
            if g.owner != self.cpu_plan.owner
                || g.tablet != subject.tablet
                || g.pod_uid != subject.pod_uid
                || g.container != subject.container
                || !g.window.contains_range(window)
            {
                return Err(LinkError::Forbidden);
            }
        }
        if !identifier(subject.pod_uid)
            || !identifier(subject.container)
            || window.min_ts >= window.max_ts
        {
            return Err(LinkError::InvalidInput);
        }
        Ok(PodGrant { window, ..subject })
    }

    /// One immutable pool borrow, one committed watermark and one deadline.
    /// Split the byte allowance between projections. Preflight both exact
    /// selections before reading rows: even series with no samples and
    /// adjacent placements coalesced in coverage count against the total.
    pub fn read<'q, F: Fs, C: Clock>(
        &self,
        grants: &[SourceGrant<'q>],
        pool: &PersistentTabletPool<F, C>,
        window: TimeRange,
        mut budget: MetricBudget,
    ) -> Result<DiagnosticView<'q>>
    where
        'a: 'q,
    {
        let start = Instant::now();
        let grant = self.authorize(grants, window)?;
        budget.max_bytes = budget
            .max_bytes
            .min(MetricBudget::MAX.max_bytes)
            .checked_sub(size_of::<DiagnosticView<'_>>())
            .ok_or(LinkError::Budget)?;
        let mut cut = ReadCut::open(pool, grant, start, budget)?;
        self.read_one(grant, &mut cut)
    }

    fn read_one<'q, F: Fs, C: Clock>(
        &self,
        grant: PodGrant<'q>,
        cut: &mut ReadCut<'_, F, C>,
    ) -> Result<DiagnosticView<'q>>
    where
        'a: 'q,
    {
        let series = self.preflight(grant, cut)?;
        self.read_window(grant, grant.window, series, cut)
    }

    fn preflight<F: Fs, C: Clock>(
        &self,
        grant: PodGrant<'_>,
        cut: &mut ReadCut<'_, F, C>,
    ) -> Result<[usize; 2]> {
        Ok([
            cut.preflight(&self.cpu_plan, grant)?,
            cut.preflight(&self.container_plan, grant)?,
        ])
    }

    fn read_window<'q, F: Fs, C: Clock>(
        &self,
        grant: PodGrant<'q>,
        window: TimeRange,
        [cpu_count, container_count]: [usize; 2],
        cut: &mut ReadCut<'_, F, C>,
    ) -> Result<DiagnosticView<'q>>
    where
        'a: 'q,
    {
        let paired = window != grant.window;
        let cpu = self
            .cpu
            .read(grant, cut.pool, window, cut.projection(cpu_count, paired)?)?;
        cut.charge(cpu.metrics())?;
        let container = self.container.read(
            grant,
            cut.pool,
            window,
            cut.projection(container_count, paired)?,
        )?;
        cut.charge(container.metrics())?;
        let identity = same_instance(cut.directory, cpu.metrics(), container.metrics(), || {
            cut.check()
        })?;
        let restart_delta = container
            .restarts_between(window.min_ts, window.max_ts)?
            .observed_delta;
        let cpu_delta = match (identity, restart_delta) {
            (Some(gap), _) => Err(gap),
            (_, Err(gap)) => Err(DiagnosticGap::RestartCounter(gap)),
            (_, Ok(0)) => continuous(cpu.between(window.min_ts, window.max_ts)?),
            (_, Ok(_)) => Err(DiagnosticGap::Restarted),
        };
        cut.check()?;
        Ok(DiagnosticView {
            cpu,
            container,
            cpu_delta,
            restart_delta,
        })
    }
}

// The caller has charged the output headers and assigned one container's
// byte allowance. All other limits belong to the entire read.
struct ReadCut<'p, F: Fs, C: Clock> {
    pool: &'p PersistentTabletPool<F, C>,
    directory: &'p ReplicaSeriesDirectory,
    watermark: ReadWatermark,
    start: Instant,
    remaining: MetricBudget,
    remaining_matches: usize,
}

impl<'p, F: Fs, C: Clock> ReadCut<'p, F, C> {
    fn open(
        pool: &'p PersistentTabletPool<F, C>,
        grant: PodGrant<'_>,
        start: Instant,
        mut budget: MetricBudget,
    ) -> Result<Self> {
        let window = grant.window;
        budget.max_series = budget.max_series.min(MetricBudget::MAX.max_series);
        budget.max_samples = budget.max_samples.min(MetricBudget::MAX.max_samples);
        budget.max_bytes /= 2;
        budget.timeout = budget.timeout.min(MetricBudget::MAX.timeout);
        if window.max_ts.saturating_sub(window.min_ts) >= 86_400_000
            || budget.max_series < 2
            || budget.max_samples == 0
            || start.elapsed() >= budget.timeout
        {
            return Err(LinkError::Budget);
        }
        let fence = pool
            .tablet_fence_state(grant.tablet)
            .map_err(|_| LinkError::Unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(LinkError::Unavailable);
        }
        let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        let (directory, _) = pool
            .tablet_directory_with_gen(grant.tablet)
            .map_err(|_| LinkError::Unavailable)?;
        Ok(Self {
            pool,
            directory,
            watermark,
            start,
            remaining: budget,
            remaining_matches: LinkBudget::MAX.max_links,
        })
    }

    fn left(&self) -> Result<Duration> {
        self.remaining
            .timeout
            .checked_sub(self.start.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or(LinkError::Budget)
    }

    fn check(&self) -> Result<()> {
        self.left().map(|_| ())
    }

    fn preflight<R: Copy + Eq>(
        &mut self,
        plan: &Registration<'_, R>,
        grant: PodGrant<'_>,
    ) -> Result<usize> {
        let selected = plan.select::<()>(
            grant,
            grant.window,
            self.remaining,
            self.directory,
            self.watermark,
            || self.check(),
        )?;
        self.remaining.max_series -= selected.ids.len();
        let matches = selected
            .selections
            .iter()
            .flat_map(|s| s.ids().iter().map(move |&id| s.windows(id).count()))
            .sum();
        self.remaining_matches = self
            .remaining_matches
            .checked_sub(matches)
            .ok_or(LinkError::Budget)?;
        Ok(selected.ids.len())
    }

    fn projection(&self, series: usize, paired: bool) -> Result<MetricBudget> {
        let mut budget = MetricBudget {
            max_series: series,
            timeout: self.left()?,
            ..self.remaining
        };
        if paired {
            // Both subviews are retained. Even an empty half needs a
            // nonzero reader limit. charge() still enforces the exact cap.
            budget.max_bytes /= 2;
            budget.max_samples = budget.max_samples.max(1);
        }
        Ok(budget)
    }

    fn charge<R, V>(&mut self, metrics: &PodMetrics<'_, R, V>) -> Result<()> {
        if metrics.watermark != self.watermark {
            return Err(LinkError::Unavailable);
        }
        // Both typed readers retain every charged row, even stale/invalid ones.
        for source in &metrics.sources {
            self.remaining.max_samples = self
                .remaining
                .max_samples
                .checked_sub(source.samples.len())
                .ok_or(LinkError::Budget)?;
        }
        Ok(())
    }
}

fn continuous(delta: CpuDelta) -> std::result::Result<CpuDelta, DiagnosticGap> {
    // A reset in just one counter can be hidden by growth in the others.
    for (counter, gap) in [
        (CpuCounter::UsageSeconds, delta.usage_seconds.err()),
        (CpuCounter::CfsPeriods, delta.periods.err()),
        (
            CpuCounter::CfsThrottledPeriods,
            delta.throttled_periods.err(),
        ),
    ] {
        if let Some(
            gap @ (CpuGap::Decreased
            | CpuGap::StartChanged
            | CpuGap::SeriesChanged
            | CpuGap::PlacementChanged),
        ) = gap
        {
            return Err(DiagnosticGap::CpuCounter(counter, gap));
        }
    }
    Ok(delta)
}

// Never export private labels. A logical restart/limit series (e.g. KSM)
// need not identify a running instance, but explicit claims must agree.
// CPU and working set must both attest the exact same runtime ID. A cgroup
// path, a shared source, or matching names alone cannot establish that ID.
fn same_instance(
    directory: &ReplicaSeriesDirectory,
    cpu: &PodMetrics<'_, CpuCounter, CpuReading>,
    container: &PodMetrics<'_, Resource, ContainerReading>,
    check: impl Fn() -> Result<()>,
) -> Result<Option<DiagnosticGap>> {
    let cpu_rows = cpu
        .sources
        .iter()
        .flat_map(|s| s.samples.iter().map(|r| (r.series_id, r.placement, true)));
    let container_rows = container.sources.iter().flat_map(|s| {
        let working = s.resource == Resource::WorkingSetBytes;
        s.samples
            .iter()
            .map(move |r| (r.series_id, r.placement, working))
    });
    let mut runtime = None;
    let mut cgroup = None;
    let mut last = None;
    let mut gap = None;
    let mut confirmed = cpu.sources.iter().any(|s| !s.samples.is_empty())
        && container
            .sources
            .iter()
            .any(|s| s.resource == Resource::WorkingSetBytes && !s.samples.is_empty());
    for (id, placement, required) in cpu_rows.chain(container_rows) {
        check()?;
        if placement != cpu.window {
            gap.get_or_insert(DiagnosticGap::PlacementChanged);
        }
        if last.replace(id) == Some(id) {
            continue;
        }
        let mut identified = false;
        let mut authorized = true;
        let found = directory.visit_labels(id, |name, value| {
            let field = match name {
                "container_id" | "container.id" | "k8s_container_id" | "k8s.container.id" => {
                    identified = !value.is_empty();
                    &mut runtime
                }
                "id" => &mut cgroup,
                _ => {
                    authorized = corroborated(directory, id, name, value);
                    return authorized;
                }
            };
            if field.replace(value).is_some_and(|old| old != value) {
                gap = Some(DiagnosticGap::IdentityConflict);
            }
            true
        });
        if !found {
            return Err(LinkError::Unavailable);
        }
        if !authorized {
            return Err(LinkError::Unknown);
        }
        if required && !identified {
            confirmed = false;
        }
    }
    if !confirmed {
        gap.get_or_insert(DiagnosticGap::UnconfirmedIdentity);
    }
    Ok(gap)
}

// CPU's single-resource reader checks the placement UIDs but does not need
// these secondary names. A joint read requires the same corroboration as
// ContainerLinks. Compare only against primary labels checked on this pin.
fn corroborated(directory: &ReplicaSeriesDirectory, id: SeriesId, name: &str, value: &str) -> bool {
    let primary = match name {
        "container_name" | "container.name" | "k8s_container_name" | "k8s.container.name" => {
            "container"
        }
        "k8s_cluster_name" | "k8s.cluster.name" => "cluster",
        "k8s_namespace_name" | "k8s.namespace.name" => "namespace",
        "pod_name" | "k8s_pod_name" | "k8s.pod.name" => "pod",
        "k8s_node_uid" | "k8s.node.uid" => "node_uid",
        "k8s_deployment_uid" | "k8s.deployment.uid" => "deployment_uid",
        "k8s_replicaset_uid" | "k8s.replicaset.uid" => "replicaset_uid",
        _ => return true,
    };
    let mut matched = false;
    directory.visit_labels(id, |key, claim| {
        matched = claim == value
            && (key == primary || (primary == "replicaset_uid" && key == "replica_set_uid"));
        !matched
    });
    matched
}

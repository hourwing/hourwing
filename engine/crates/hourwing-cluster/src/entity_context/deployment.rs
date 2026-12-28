// SPDX-License-Identifier: Apache-2.0
//! Opt-in, read-only evidence for one Deployment on one local pool. The
//! store owns routing checks, UTC slicing, paged history and bitmap reads.
//! No combination of these local cuts certifies a common snapshot, complete
//! routing, or a complete account of the Deployment's Pods.

use super::{
    chain, charge, identifier, push, stale, uid, ContextBudget, ContextEntity, ContextError, Limit,
    Observation, ObservedPath, PlacementEdge, Relation, Result,
};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{EntityScope, PodPlacement};
use hourwing_tablet_contract::{
    Clock, OriginSeq, ReadWatermark, ScopeGroupId, SlotRange, TabletId, TimeRange, TimedSample,
};
use hourwing_tablet_store::PersistentTabletPool;
use std::collections::BTreeSet;
use std::mem::size_of;
use std::time::Instant;

/// Bound the product of tablets, UTC slices and metrics independently of
/// how many points any of them will return.
const MAX_SCANS: usize = 1024;

/// Supplied by the trusted host, never derived from request selectors.
/// Each route carries the expected current committed cut of a local primary.
#[derive(Clone, Copy)]
pub struct DeploymentGrant<'a> {
    pub owner: EntityScope<'a>,
    pub scope_group: ScopeGroupId,
    pub deployment_uid: &'a str,
    pub window: TimeRange,
    pub routes: &'a [(TabletId, SlotRange, ReadWatermark)],
    pub allowed_nodes: &'a BTreeSet<&'a str>,
    pub allowed_metrics: &'a BTreeSet<&'a str>,
}

#[derive(Clone, Copy, Debug)]
pub struct DeploymentQuery<'a> {
    pub deployment_uid: &'a str,
    pub metrics: &'a [&'a str],
    /// Inclusive milliseconds, at most 24 hours, possibly crossing midnight.
    pub window: TimeRange,
    /// Must explicitly permit all three hops. All scans share these limits.
    pub budget: ContextBudget,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PointPath {
    /// Exactly one committed non-stale winner. The three edge indices are
    /// inseparable, even if another metric witnesses some of the same edges.
    pub path: ObservedPath,
    pub origin: OriginSeq,
    pub start_timestamp_ms: i64,
}

/// A completed bitmap scan, including empty ones. An empty scan says only
/// that no confirmed point was returned. It cannot establish series presence
/// or identity coverage. Stale markers count as input and never supply edges.
#[derive(Debug, Eq, PartialEq)]
pub struct DeploymentScan<'a> {
    pub tablet_id: TabletId,
    pub slots: SlotRange,
    pub watermark: ReadWatermark,
    pub window: TimeRange,
    pub metric: &'a str,
    pub stale_samples: usize,
    pub paths: Vec<PointPath>,
}

impl DeploymentScan<'_> {
    pub fn empty_read(&self) -> bool {
        self.stale_samples == 0 && self.paths.is_empty()
    }
}

/// Positive evidence only. A path's validity is a placement interval clipped
/// to this scan. Only its observation timestamp proves a measurement.
#[derive(Debug, Eq, PartialEq)]
pub struct DeploymentGraph<'a> {
    pub owner: EntityScope<'a>,
    pub scope_group: ScopeGroupId,
    pub deployment_uid: &'a str,
    pub window: TimeRange,
    pub entities: Vec<ContextEntity<'a>>,
    pub edges: Vec<PlacementEdge>,
    /// UTC day, then tablet ID, then exact metric name.
    pub scans: Vec<DeploymentScan<'a>>,
    /// Where the supplied history has *no* placement for this Deployment.
    /// Independent of empty reads. Even outside these gaps, the completeness
    /// of the roster and the connection to an empty metric remain unknown.
    pub history_gaps: Vec<TimeRange>,
}

struct Source<'a, F: Fs, C: Clock> {
    pool: &'a PersistentTabletPool<F, C>,
    grant: DeploymentGrant<'a>,
    batches: &'a [&'a [PodPlacement<'a>]],
    page_bytes: usize,
}

pub struct DeploymentContext<'a, F: Fs, C: Clock>(Option<Source<'a, F, C>>);

impl<F: Fs, C: Clock> Default for DeploymentContext<'_, F, C> {
    fn default() -> Self {
        Self(None)
    }
}

impl<'a, F: Fs, C: Clock> DeploymentContext<'a, F, C> {
    /// Bind an authenticated issuer, independent grants and authoritative
    /// placement batches to this immutable pool. Nothing is installed globally.
    pub fn register(
        pool: &'a PersistentTabletPool<F, C>,
        grant: DeploymentGrant<'a>,
        batches: &'a [&'a [PodPlacement<'a>]],
        page_bytes: usize,
    ) -> Result<Self> {
        if grant.owner.scope.is_reserved()
            || !grant.owner.cluster.is_some_and(identifier)
            || !identifier(grant.owner.namespace)
            || !identifier(grant.deployment_uid)
            || grant.window.min_ts > grant.window.max_ts
            || grant.routes.is_empty()
            || grant.allowed_nodes.len() > 1024
            || !grant.allowed_nodes.iter().all(|s| identifier(s))
            || page_bytes == 0
        {
            return Err(ContextError::InvalidInput);
        }
        Ok(Self(Some(Source {
            pool,
            grant,
            batches,
            page_bytes,
        })))
    }

    /// The caller scope comes from authentication. A late error, including
    /// exhaustion of a cumulative budget, discards the entire projection.
    /// Timeouts are cooperative across synchronous storage calls.
    /// The store reports one admission error for point, scan and byte limits,
    /// mapped by ContextError to Budget(InputBytes).
    pub fn query(
        &self,
        caller: EntityScope<'_>,
        request: DeploymentQuery<'_>,
    ) -> Result<DeploymentGraph<'a>> {
        let source = self.0.as_ref().ok_or(ContextError::Disabled)?;
        let grant = source.grant;
        let DeploymentQuery {
            deployment_uid,
            metrics,
            window,
            budget,
        } = request;
        let start = Instant::now();
        let check = || {
            if start.elapsed() >= budget.timeout.min(ContextBudget::MAX.timeout) {
                return Err(ContextError::Budget(Limit::Timeout));
            }
            Ok(())
        };
        if caller != grant.owner
            || deployment_uid != grant.deployment_uid
            || !grant.window.contains_range(window)
        {
            return Err(ContextError::Forbidden);
        }
        if window.min_ts > window.max_ts || metrics.is_empty() {
            return Err(ContextError::InvalidInput);
        }
        if window.max_ts.saturating_sub(window.min_ts) >= 86_400_000 {
            return Err(ContextError::Budget(Limit::Window));
        }
        if !(3..=ContextBudget::MAX.max_hops).contains(&budget.max_hops) {
            return Err(ContextError::Budget(Limit::Hops));
        }
        let max_views = MAX_SCANS / metrics.len();
        if grant.routes.len() > max_views {
            return Err(ContextError::Budget(Limit::Fanout));
        }
        for &metric in metrics {
            if metric.is_empty() || metric.len() > 255 {
                return Err(ContextError::InvalidInput);
            }
            if !grant.allowed_metrics.contains(metric) {
                return Err(ContextError::Forbidden);
            }
        }
        check()?;
        let mut input = budget
            .max_input_bytes
            .min(ContextBudget::MAX.max_input_bytes);
        // read reserves its entire point vector up front. Limit the reservation
        // even at the default sample cap, leaving room for history and bitmaps.
        // The store charges the actual full layout, scratch and histogram data.
        let reservation = input / 2 / size_of::<(PodPlacement<'_>, TimedSample)>();
        let max_points = budget.max_samples.min(ContextBudget::MAX.max_samples);
        if max_points == 0 {
            return Err(ContextError::Budget(Limit::Samples));
        }
        let reader = source
            .pool
            .local_entity_window(
                grant.scope_group,
                caller.scope,
                window,
                grant.routes,
                max_views,
            )
            .paged_deployment_metrics_across(
                grant.owner,
                grant.deployment_uid,
                source.batches,
                grant.allowed_nodes,
                source.page_bytes,
                input,
            )?;
        check()?;
        let raw = reader.read(
            metrics,
            grant.allowed_metrics,
            MAX_SCANS,
            max_points.min(reservation),
        )?;
        check()?;
        charge(&mut input, raw.charged_bytes, Limit::InputBytes)?;
        // Keep only references to trusted records. The store already checked
        // ownership, non-overlap and authorization across all batches. Rebind
        // by exact version and full equality, never by an alias or a time join.
        let mut history = Vec::new();
        for p in source.batches.iter().copied().flatten() {
            check()?;
            if p.deployment_uid == grant.deployment_uid && lifetime(p).intersect(window).is_some() {
                push(&mut history, p, &mut input, Limit::InputBytes)?;
            }
        }
        history.sort_unstable_by_key(|p| (p.from_ms, p.pod_uid));
        let mut projection = Projection::new(grant, window, budget)?;
        projection.gaps(&history)?;
        // stale() checks histogram storage too. These same buffers have
        // already been charged by read, so verify against that charge once.
        let mut admitted = raw.charged_bytes;
        for scan in &raw.scans {
            check()?;
            let day = &raw.reads[scan.read_index];
            let metric = *grant
                .allowed_metrics
                .get(scan.metric)
                .ok_or(ContextError::Forbidden)?;
            let mut result = DeploymentScan {
                tablet_id: day.tablet_id,
                slots: day.slots,
                watermark: day.watermark,
                window: day.window,
                metric,
                stale_samples: 0,
                paths: Vec::new(),
            };
            charge(&mut projection.output, metric.len(), Limit::OutputBytes)?;
            for point in &raw.points[scan.points.clone()] {
                check()?;
                if stale(&point.sample.value, &mut admitted)? {
                    result.stale_samples += 1;
                    continue;
                }
                let p = point.placement;
                let index = history
                    .binary_search_by_key(&(p.from_ms, p.pod_uid), |v| (v.from_ms, v.pod_uid))
                    .map_err(|_| ContextError::ConflictingHistory)?;
                let version = history[index];
                if version.owner != caller || !grant.allowed_nodes.contains(version.node_uid) {
                    return Err(ContextError::Forbidden);
                }
                if *version != p
                    || point.tablet_id != day.tablet_id
                    || point.watermark != day.watermark
                    || point.metric != metric
                {
                    return Err(ContextError::ConflictingHistory);
                }
                projection.witness(&mut result, *version, &point.sample)?;
            }
            push(
                &mut projection.graph.scans,
                result,
                &mut projection.output,
                Limit::OutputBytes,
            )?;
        }
        check()?;
        Ok(projection.graph)
    }
}

// Only called after successful paged history validation of [from, until).
fn lifetime(p: &PodPlacement<'_>) -> TimeRange {
    TimeRange {
        min_ts: p.from_ms,
        max_ts: p.until_ms.map_or(i64::MAX, |end| end - 1),
    }
}

struct Projection<'a> {
    graph: DeploymentGraph<'a>,
    entities_left: usize,
    edges_left: usize,
    fanout_left: [usize; 4],
    output: usize,
}

// Shared dictionaries across every receipt. Charge a new member once,
// while a repeated observation still pays for its own PointPath.
fn intern<T: Eq>(
    values: &mut Vec<T>,
    value: T,
    output: &mut usize,
    admit: impl FnOnce(&mut usize) -> Result<()>,
) -> Result<usize> {
    if let Some(index) = values.iter().position(|v| *v == value) {
        return Ok(index);
    }
    admit(output)?;
    push(values, value, output, Limit::OutputBytes)?;
    Ok(values.len() - 1)
}

impl<'a> Projection<'a> {
    fn new(grant: DeploymentGrant<'a>, window: TimeRange, budget: ContextBudget) -> Result<Self> {
        let mut output = budget
            .max_output_bytes
            .min(ContextBudget::MAX.max_output_bytes);
        charge(
            &mut output,
            size_of::<DeploymentGraph<'_>>()
                + grant.owner.cluster.map_or(0, str::len)
                + grant.owner.namespace.len()
                + grant.deployment_uid.len(),
            Limit::OutputBytes,
        )?;
        Ok(Self {
            graph: DeploymentGraph {
                owner: grant.owner,
                scope_group: grant.scope_group,
                deployment_uid: grant.deployment_uid,
                window,
                entities: Vec::new(),
                edges: Vec::new(),
                scans: Vec::new(),
                history_gaps: Vec::new(),
            },
            entities_left: budget.max_entities.min(ContextBudget::MAX.max_entities),
            edges_left: budget.max_edges.min(ContextBudget::MAX.max_edges),
            fanout_left: [budget.max_fanout.min(ContextBudget::MAX.max_fanout); 4],
            output,
        })
    }

    fn gaps(&mut self, history: &[&PodPlacement<'_>]) -> Result<()> {
        let mut rest = self.graph.window;
        for p in history {
            if p.from_ms > rest.min_ts {
                push(
                    &mut self.graph.history_gaps,
                    TimeRange {
                        min_ts: rest.min_ts,
                        max_ts: p.from_ms - 1,
                    },
                    &mut self.output,
                    Limit::OutputBytes,
                )?;
            }
            let end = lifetime(p).max_ts;
            if end >= rest.max_ts {
                return Ok(());
            }
            rest.min_ts = rest.min_ts.max(end + 1);
        }
        push(
            &mut self.graph.history_gaps,
            rest,
            &mut self.output,
            Limit::OutputBytes,
        )
    }

    fn witness(
        &mut self,
        scan: &mut DeploymentScan<'a>,
        version: PodPlacement<'a>,
        sample: &TimedSample,
    ) -> Result<()> {
        let valid = lifetime(&version)
            .intersect(scan.window)
            .and_then(|w| w.intersect(self.graph.window))
            .filter(|w| (w.min_ts..=w.max_ts).contains(&sample.timestamp_ms))
            .ok_or(ContextError::ConflictingHistory)?;
        let mut indices = [0; 4];
        for (hops, identity) in chain(version).into_iter().enumerate() {
            indices[hops] = intern(
                &mut self.graph.entities,
                ContextEntity { identity, hops },
                &mut self.output,
                |output| {
                    charge(&mut self.entities_left, 1, Limit::Entities)?;
                    if hops != 0 {
                        charge(&mut self.fanout_left[hops], 1, Limit::Fanout)?;
                    }
                    charge(output, uid(identity)?.len(), Limit::OutputBytes)
                },
            )?;
        }
        let [deployment, rs, pod, node] = indices;
        let mut link = |from, to, relation| {
            intern(
                &mut self.graph.edges,
                PlacementEdge {
                    from,
                    to,
                    relation,
                    valid,
                },
                &mut self.output,
                |_| charge(&mut self.edges_left, 1, Limit::Edges),
            )
            .map(Some)
        };
        let path = ObservedPath {
            valid,
            edges: [
                link(rs, deployment, Relation::OwnedBy)?,
                link(pod, rs, Relation::OwnedBy)?,
                link(pod, node, Relation::RunsOn)?,
            ],
            observation: Observation {
                timestamp_ms: sample.timestamp_ms,
                series_id: sample.series_id,
            },
        };
        push(
            &mut scan.paths,
            PointPath {
                path,
                origin: sample.origin,
                start_timestamp_ms: sample.start_timestamp_ms,
            },
            &mut self.output,
            Limit::OutputBytes,
        )
    }
}

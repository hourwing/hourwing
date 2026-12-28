// SPDX-License-Identifier: Apache-2.0
//! Offline candidate placement for one TCP VIP, on one tablet. The host
//! authenticates one issuer for BOTH captures (see the two importers for
//! clock, completeness and Binding requirements) and supplies a fresh grant
//! on each read. The optional Node UID is exact. No label selectors, metric
//! expressions or user-supplied grants.
//!
//! Half-open segments include unready members. A confirmed placement is
//! independent of the metric. A witness is the first non-stale committed
//! point in that exact intersection, breaking ties by series ID. Neither
//! fact shows VIP traffic, node health, failure isolation or availability.

#[path = "../kube_entity_history/import.rs"]
pub mod pods;
#[path = "../kube_service_watch/import.rs"]
pub(super) mod service_watch;
#[path = "placement/watch.rs"]
pub mod watch;

use hourwing_cluster::entity_context::{
    ContextBudget, ContextError, ContextGraph, ContextQuery, CoverageKind, Direction,
    EntityContext, Limit, Mode, Relation,
};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::entity_events::{PodHistory, PodQuery, PodVersion};
use hourwing_tablet_contract::series::entity::{
    Entity, EntityHistory, EntityQuery, EntityScope, EntitySelection, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, ReadWatermark, ReplicaSeriesDirectory, ScopeId, SeriesId, TabletId, TabletRole,
    TimeRange,
};
use hourwing_tablet_store::PersistentTabletPool;
use serde::Serialize;
use service_watch::history::{self, Membership, ServiceHistory};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Write};
use std::mem::size_of;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use ContextError::{Budget as Exceeded, ConflictingHistory, Forbidden, InvalidInput, Unavailable};
type Result<T> = std::result::Result<T, ContextError>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Principal<'a> {
    pub subject: &'a str,
    pub owner: EntityScope<'a>,
}

/// One Service name and address. Each Service UID authorizes exact
/// (Pod UID, Node UID) pairs, never a cross product across generations.
/// An empty set authorizes a witnessed empty inventory for that UID.
pub struct Grant<'a> {
    pub principal: Principal<'a>,
    pub tablet: TabletId,
    pub window: TimeRange,
    pub service: &'a str,
    pub tcp_vip: SocketAddr,
    pub generations: BTreeMap<&'a str, BTreeSet<(&'a str, &'a str)>>,
    pub metric: &'a str,
}

impl Grant<'_> {
    // A Node selector needs an explicit pair in the current grant, even
    // when the window contains only gaps or empty inventories. This check
    // cannot authorize any placement across Service generations.
    fn authorize_node(&self, node_uid: &str, limits: &Limits) -> Result<()> {
        if !identifier(node_uid) {
            return Err(InvalidInput);
        }
        for (&service_uid, pairs) in &self.generations {
            limits.remaining()?;
            for &(pod, node) in pairs {
                limits.remaining()?;
                if node == node_uid && identifier(pod) && identifier(service_uid) {
                    return Ok(());
                }
            }
        }
        Err(Forbidden)
    }
}

/// Cap fanout per inventory and paths across the complete authorization
/// plan. Only selected paths consume metric shares and series, including
/// repeated IDs in new intervals. EntityContext does not expose consumption,
/// so split bytes and points up front. Stale winners count against the point
/// limit. Unused shares expire.
/// Index construction, storage pins, decoding and caches are separate.
/// Timeouts are cooperative across synchronous calls.
#[derive(Clone, Copy)]
pub struct Budget {
    pub max_fanout: usize,
    pub max_paths: usize,
    pub max_series: usize,
    pub max_points: usize,
    pub max_query_bytes: usize,
    pub max_output_bytes: usize,
    pub timeout: Duration,
}

impl Budget {
    pub const MAX: Self = Self {
        max_fanout: 128,
        max_paths: 512,
        max_series: 8192,
        max_points: ContextBudget::MAX.max_samples,
        max_query_bytes: 16 << 20,
        max_output_bytes: 1 << 20,
        timeout: ContextBudget::MAX.timeout,
    };
}

#[derive(Serialize)]
struct Report<'a> {
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    tablet: TabletId,
    watermark: ReadWatermark,
    service: &'a str,
    tcp_vip: SocketAddr,
    metric: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    node_uid: Option<&'a str>,
    segments: Vec<Segment<'a>>,
}

#[derive(Serialize)]
struct Segment<'a> {
    from_ms: i64,
    until_ms: i64,
    #[serde(flatten)]
    membership: Distribution<'a>,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Distribution<'a> {
    /// Incomplete Service, EndpointSlice or placement evidence. No subset.
    Unknown,
    KnownEmpty {
        service_uid: &'a str,
        inferred_via: &'static str,
    },
    /// Confirmed nonempty inventory, no placement on the requested UID.
    NoMatchOnNode {
        service_uid: &'a str,
        inferred_via: &'static str,
    },
    Candidates {
        service_uid: &'a str,
        inferred_via: &'static str,
        placement_via: &'static str,
        nodes: Vec<Node<'a>>,
    },
}

#[derive(Serialize)]
struct Node<'a> {
    node_uid: &'a str,
    pods: Vec<Pod<'a>>,
}

#[derive(Serialize)]
struct Pod<'a> {
    pod_uid: &'a str,
    #[serde(flatten)]
    metric: Evidence,
}

#[derive(Serialize)]
#[serde(tag = "evidence", rename_all = "snake_case")]
enum Evidence {
    NoMatchingSeries,
    NoCommittedSample,
    Witnessed {
        timestamp_ms: i64,
        series_id: SeriesId,
    },
}

pub struct Capture<'a> {
    owner: EntityScope<'a>,
    services: ServiceHistory<'a>,
    paths: EntityHistory,
    pods: PodHistory,
}

impl<'a> Capture<'a> {
    pub fn import(owner: EntityScope<'a>, services: &[u8], snapshots: &[u8]) -> Result<Self> {
        if owner.scope.is_reserved() {
            return Err(Forbidden);
        }
        let services = ServiceHistory::import(owner, services)?;
        let bytes = 8 << 20;
        let (paths, pods) = pods::import_history(owner, snapshots, bytes, Some(bytes)).map_err(
            |error| match error {
                pods::Error::Entity(e) => ContextError::from(e),
                _ => InvalidInput,
            },
        )?;
        Ok(Self {
            owner,
            services,
            paths,
            pods: pods.ok_or(InvalidInput)?,
        })
    }
}

fn identifier(s: &str) -> bool {
    (1..=253).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn reserve<T>(count: usize, left: &mut usize) -> Result<Vec<T>> {
    if count > *left / size_of::<T>() {
        return Err(Exceeded(Limit::InputBytes));
    }
    let mut rows = Vec::new();
    rows.try_reserve_exact(count)
        .map_err(|_| Exceeded(Limit::InputBytes))?;
    *left = left
        .checked_sub(rows.capacity() * size_of::<T>())
        .ok_or(Exceeded(Limit::InputBytes))?;
    Ok(rows)
}

struct Limits {
    started: Instant,
    budget: Budget,
    projection: usize,
    share: usize,
    samples: usize,
    extra: usize,
}

impl Limits {
    fn new(mut budget: Budget) -> Self {
        budget.max_query_bytes = budget.max_query_bytes.min(Budget::MAX.max_query_bytes);
        budget.max_output_bytes = budget.max_output_bytes.min(Budget::MAX.max_output_bytes);
        budget.max_paths = budget.max_paths.min(Budget::MAX.max_paths);
        budget.max_series = budget.max_series.min(Budget::MAX.max_series);
        budget.max_points = budget.max_points.min(Budget::MAX.max_points);
        budget.max_fanout = budget.max_fanout.min(Budget::MAX.max_fanout);
        budget.timeout = budget.timeout.min(Budget::MAX.timeout);
        Self {
            started: Instant::now(),
            budget,
            projection: budget.max_query_bytes / 8,
            share: 0,
            samples: 0,
            extra: 0,
        }
    }

    fn remaining(&self) -> Result<Duration> {
        self.budget
            .timeout
            .checked_sub(self.started.elapsed())
            .filter(|d| !d.is_zero())
            .ok_or(Exceeded(Limit::Timeout))
    }

    fn history(&self) -> Result<history::Budget> {
        // One quarter for the resolver's charged items including Vec growth,
        // one eighth for a transient Pod lookup, one eighth for projection.
        Ok(history::Budget {
            max_fanout: self.budget.max_fanout,
            max_items: self.budget.max_query_bytes / 4 / (2 * size_of::<history::Segment<'_>>()),
            lookup_bytes: self.budget.max_query_bytes / 8,
            timeout: self.remaining()?,
        })
    }

    fn per_path(&self, count: usize) -> usize {
        self.budget.max_query_bytes / 2 / count.max(1)
    }

    fn partition_metrics(&mut self, count: usize) {
        let divisor = count.max(1);
        self.share = self.per_path(count);
        self.samples = self.budget.max_points / divisor;
        self.extra = self.budget.max_points % divisor;
    }

    fn context(&mut self) -> Result<ContextBudget> {
        let extra = usize::from(self.extra > 0);
        self.extra -= extra;
        // Pod lookups take one eighth across all paths. Selected paths
        // share one eighth each for series selection, label verification
        // and graph output, plus four eighths for context input.
        Ok(ContextBudget {
            max_hops: 1,
            max_entities: 2,
            max_edges: 1,
            max_fanout: 1,
            max_samples: self.samples + extra,
            max_input_bytes: self.share / 2,
            max_output_bytes: self.share / 8,
            timeout: self.remaining()?,
        })
    }
}

impl Capture<'_> {
    // Resolve every placement BEFORE reading even the first tablet. Keep the
    // resolver's order between segments and group only within a segment.
    fn authorize(
        &self,
        grant: &Grant<'_>,
        plan: &[history::Segment<'_>],
        limits: &mut Limits,
    ) -> Result<Vec<PodPlacement<'_>>> {
        let count = plan
            .iter()
            .map(|segment| match &segment.membership {
                Membership::Known(set) => set.backends.len(),
                Membership::Unknown => 0,
            })
            .sum();
        if count > limits.budget.max_paths {
            return Err(Exceeded(Limit::Fanout));
        }
        let lookup_bytes = limits.per_path(count) / 8;
        let mut paths = reserve(count, &mut limits.projection)?;
        for segment in plan {
            limits.remaining()?;
            let Membership::Known(set) = &segment.membership else {
                continue;
            };
            let allowed = grant.generations.get(set.service_uid).ok_or(Forbidden)?;
            if set.service != grant.service || !identifier(set.service_uid) {
                return Err(Forbidden);
            }
            let start = paths.len();
            for backend in &set.backends {
                limits.remaining()?;
                let query = PodQuery {
                    owner: self.owner,
                    pod_uid: backend.pod_uid,
                    max_bytes: lookup_bytes,
                };
                let path = self
                    .pods
                    .at(query, segment.from_ms)?
                    .and_then(PodVersion::placement)
                    .ok_or(ConflictingHistory)?;
                if path.owner != self.owner
                    || path.pod_uid != backend.pod_uid
                    || path.pod != backend.pod
                    || path.instance.parse::<SocketAddr>() != Ok(backend.instance)
                    || path.from_ms > segment.from_ms
                    || path.until_ms.is_none_or(|end| end < segment.until_ms)
                {
                    return Err(ConflictingHistory);
                }
                if !identifier(path.pod_uid)
                    || !identifier(path.node_uid)
                    || !allowed.contains(&(path.pod_uid, path.node_uid))
                {
                    return Err(Forbidden);
                }
                paths.push(path);
            }
            paths[start..].sort_unstable_by_key(|p| (p.node_uid, p.pod_uid));
        }
        Ok(paths)
    }

    pub(super) fn service_segments(
        &self,
        grant: &Grant<'_>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
    ) -> Result<Vec<history::Segment<'_>>> {
        let limits = Limits::new(budget);
        Ok(self.services.query(
            self.owner,
            &self.pods,
            grant.tcp_vip,
            from_ms,
            until_ms,
            limits.history()?,
        )?)
    }

    /// Only the half-open time bounds are request parameters. Return one
    /// complete JSON document (including newline) or discard the whole read.
    pub fn read<F: Fs, C: Clock>(
        &self,
        caller: Principal<'_>,
        grant: &Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
    ) -> Result<Vec<u8>> {
        self.read_selected(caller, grant, pool, None, (from_ms, until_ms), budget)
    }

    /// Read candidates on one exact, currently granted Node UID in [from, until).
    /// The report names the requested `node_uid`. An interval with members
    /// elsewhere is `no_match_on_node`, distinct from `known_empty` and
    /// `unknown`. No placement or witness establishes traffic or Node health.
    pub fn read_by_node_uid<F: Fs, C: Clock>(
        &self,
        caller: Principal<'_>,
        grant: &Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        node_uid: &str,
        bounds: (i64, i64),
        budget: Budget,
    ) -> Result<Vec<u8>> {
        self.read_selected(caller, grant, pool, Some(node_uid), bounds, budget)
    }

    fn read_selected<F: Fs, C: Clock>(
        &self,
        caller: Principal<'_>,
        grant: &Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        node_uid: Option<&str>,
        (from_ms, until_ms): (i64, i64),
        budget: Budget,
    ) -> Result<Vec<u8>> {
        let mut limits = Limits::new(budget);
        let window = TimeRange::half_open(from_ms, until_ms).map_err(|_| InvalidInput)?;
        if caller != grant.principal
            || caller.owner != self.owner
            || caller.subject.trim().is_empty()
            || grant.generations.is_empty()
            || !grant.window.contains_range(window)
        {
            return Err(Forbidden);
        }
        if !grant.tablet.is_valid()
            || !identifier(grant.service)
            || !(1..=255).contains(&grant.metric.len())
            || !grant.metric.bytes().enumerate().all(|(i, b)| {
                b.is_ascii_alphabetic() || matches!(b, b'_' | b':') || (i > 0 && b.is_ascii_digit())
            })
        {
            return Err(InvalidInput);
        }
        if until_ms.saturating_sub(from_ms) > 86_400_000 {
            return Err(Exceeded(Limit::Window));
        }
        let plan = self.services.query(
            self.owner,
            &self.pods,
            grant.tcp_vip,
            from_ms,
            until_ms,
            limits.history()?,
        )?;
        let placements = self.authorize(grant, &plan, &mut limits)?;
        let selected = if let Some(uid) = node_uid {
            grant.authorize_node(uid, &limits)?;
            placements
                .iter()
                .filter(|path| path.node_uid == uid)
                .count()
        } else {
            placements.len()
        };
        limits.partition_metrics(selected);
        limits.remaining()?;

        // Even an empty or unresolved inventory needs a serving tablet.
        // The same immutable borrow covers the directory and all context pins.
        let fence = pool
            .tablet_fence_state(grant.tablet)
            .map_err(|_| Unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(Unavailable);
        }
        let watermark = ReadWatermark::new(fence.installed_epoch, fence.committed_seq);
        let (directory, _) = pool
            .tablet_directory_with_gen(grant.tablet)
            .map_err(|_| Unavailable)?;
        let reader = Reader {
            grant,
            pool,
            directory,
            watermark,
            paths: &self.paths,
        };
        let mut pending = placements.as_slice();
        let mut segments = reserve(plan.len(), &mut limits.projection)?;
        for segment in plan {
            limits.remaining()?;
            let history::Segment {
                from_ms,
                until_ms,
                membership,
            } = segment;
            let membership = match membership {
                Membership::Unknown => Distribution::Unknown,
                Membership::Known(set) if set.backends.is_empty() => Distribution::KnownEmpty {
                    service_uid: set.service_uid,
                    inferred_via: set.inferred_via,
                },
                Membership::Known(set) => {
                    let (members, rest) = pending
                        .split_at_checked(set.backends.len())
                        .ok_or(ConflictingHistory)?;
                    pending = rest;
                    let range =
                        TimeRange::half_open(from_ms, until_ms).map_err(|_| ConflictingHistory)?;
                    // Consume the entire inventory above. Only this segment's
                    // sorted run for the requested UID can reach the reader.
                    let members = if let Some(uid) = node_uid {
                        let start = members.partition_point(|p| p.node_uid < uid);
                        let end = members.partition_point(|p| p.node_uid <= uid);
                        members.get(start..end).ok_or(ConflictingHistory)?
                    } else {
                        members
                    };
                    if members.is_empty() {
                        Distribution::NoMatchOnNode {
                            service_uid: set.service_uid,
                            inferred_via: set.inferred_via,
                        }
                    } else {
                        Distribution::Candidates {
                            service_uid: set.service_uid,
                            inferred_via: set.inferred_via,
                            placement_via: "confirmed_binding",
                            nodes: reader.group(set.service_uid, range, members, &mut limits)?,
                        }
                    }
                }
            };
            segments.push(Segment {
                from_ms,
                until_ms,
                membership,
            });
        }
        if !pending.is_empty() {
            return Err(ConflictingHistory);
        }
        let report = Report {
            scope: self.owner.scope,
            cluster: self.owner.cluster.ok_or(InvalidInput)?,
            namespace: self.owner.namespace,
            tablet: grant.tablet,
            watermark,
            service: grant.service,
            tcp_vip: grant.tcp_vip,
            metric: grant.metric,
            node_uid,
            segments,
        };
        let mut buffer = vec![0; limits.budget.max_output_bytes];
        let mut writer = Cursor::new(buffer.as_mut_slice());
        serde_json::to_writer(&mut writer, &report).map_err(|_| Exceeded(Limit::OutputBytes))?;
        writer
            .write_all(b"\n")
            .map_err(|_| Exceeded(Limit::OutputBytes))?;
        let len = writer.position() as usize;
        buffer.truncate(len);
        limits.remaining()?;
        Ok(buffer)
    }
}

struct Reader<'a, F: Fs, C: Clock> {
    grant: &'a Grant<'a>,
    pool: &'a PersistentTabletPool<F, C>,
    directory: &'a ReplicaSeriesDirectory,
    watermark: ReadWatermark,
    paths: &'a EntityHistory,
}

impl<F: Fs, C: Clock> Reader<'_, F, C> {
    fn group<'a>(
        &self,
        service_uid: &str,
        window: TimeRange,
        placements: &[PodPlacement<'a>],
        limits: &mut Limits,
    ) -> Result<Vec<Node<'a>>> {
        let groups = placements.chunk_by(|a, b| a.node_uid == b.node_uid);
        let mut nodes = reserve(placements.len(), &mut limits.projection)?;
        for group in groups {
            let mut pods = reserve(group.len(), &mut limits.projection)?;
            for &path in group {
                let metric = self.witness(service_uid, window, path, limits)?;
                pods.push(Pod {
                    pod_uid: path.pod_uid,
                    metric,
                });
            }
            nodes.push(Node {
                node_uid: group.first().ok_or(ConflictingHistory)?.node_uid,
                pods,
            });
        }
        Ok(nodes)
    }

    fn witness(
        &self,
        service_uid: &str,
        window: TimeRange,
        path: PodPlacement<'_>,
        limits: &mut Limits,
    ) -> Result<Evidence> {
        // Permit just this already authorized RUNS_ON target. Never walk
        // back from a shared Node to Pods outside this Service interval.
        let selected = self.validate_series(service_uid, window, path, limits)?;
        let nodes = [path.node_uid];
        let context = EntityContext::register(path.owner, self.paths, &nodes)?;
        let graph = context.query(
            path.owner,
            self.pool,
            ContextQuery {
                tablet: self.grant.tablet,
                anchor: Entity::Pod(path.pod_uid),
                metric: self.grant.metric,
                window,
                direction: Direction::Downstream,
                mode: Mode::Explore,
                budget: limits.context()?,
            },
        )?;
        if graph.owner != self.grant.principal.owner
            || graph.tablet != self.grant.tablet
            || graph.watermark != self.watermark
        {
            return Err(Unavailable);
        }
        let evidence = verify_path(&graph, window, path)?;
        if let Evidence::Witnessed {
            series_id,
            timestamp_ms,
        } = evidence
        {
            if selected.placement_at(series_id, timestamp_ms) != Some(path)
                || !self.directory.matches_metric_visible(
                    series_id,
                    path.owner.scope,
                    self.watermark,
                    self.grant.metric,
                )
            {
                return Err(Forbidden);
            }
        }
        Ok(evidence)
    }

    // Context reports only the first witness. A later contradictory series
    // must not hide behind it. Probe only conflicting definitions, since a
    // dormant series from an earlier reuse may still be in the directory.
    fn validate_series(
        &self,
        service_uid: &str,
        window: TimeRange,
        path: PodPlacement<'_>,
        limits: &mut Limits,
    ) -> Result<EntitySelection<'_>> {
        limits.remaining()?;
        let selected = self.paths.select(
            self.directory,
            path.owner.scope,
            self.watermark,
            None,
            window,
            EntityQuery {
                entity: Entity::Pod(path.pod_uid),
                metric: self.grant.metric,
                labels: &[],
                max_bytes: limits.share / 8,
            },
        )?;
        limits.budget.max_series = limits
            .budget
            .max_series
            .checked_sub(selected.ids().len())
            .ok_or(Exceeded(Limit::Fanout))?;
        let mut bytes = limits.share / 8;
        let mut conflicts = reserve(selected.ids().len(), &mut bytes)?;
        for &id in selected.ids() {
            limits.remaining()?;
            if selected.placement_at(id, window.min_ts) != Some(path) {
                return Err(ConflictingHistory);
            }
            if !self.consistent(id, service_uid, path, &mut bytes)? {
                conflicts.push(id);
            }
        }
        if !conflicts.is_empty() {
            // At most one winner, immediately fatal. A successful probe
            // consumes zero points, leaving the entire share for Context.
            self.pool
                .open_selected_read_view(
                    self.grant.tablet,
                    path.owner.scope,
                    self.watermark,
                    &[window],
                )
                .map_err(|_| Unavailable)?
                .visit_series_selected_with_stop(
                    &[window],
                    Some(&conflicts),
                    |_, out| {
                        out.push(window);
                        true
                    },
                    || limits.remaining().err(),
                    |_| Unavailable,
                    |_, _| {
                        Err(if limits.samples == 0 && limits.extra == 0 {
                            Exceeded(Limit::Samples)
                        } else {
                            Forbidden
                        })
                    },
                )?;
        }
        Ok(selected)
    }

    // Exact postings already enforce scope, visibility, metric, cluster,
    // namespace, Pod name, optional instance and uid/pod_uid. Recheck
    // additional explicit labels without copying arbitrary series data.
    fn consistent(
        &self,
        id: SeriesId,
        service_uid: &str,
        path: PodPlacement<'_>,
        bytes: &mut usize,
    ) -> Result<bool> {
        let mut consistent = true;
        let mut exhausted = false;
        let found = self.directory.visit_labels(id, |name, value| {
            let Some(left) = bytes.checked_sub(name.len() + value.len()) else {
                exhausted = true;
                return false;
            };
            *bytes = left;
            let expected = match name {
                "instance" => path.instance,
                "k8s.cluster.name" | "k8s_cluster_name" => path.owner.cluster.unwrap_or_default(),
                "k8s.namespace.name" | "k8s_namespace_name" => path.owner.namespace,
                "service" | "service_name" | "k8s_service_name" | "k8s.service.name" => {
                    self.grant.service
                }
                "service_uid" | "k8s_service_uid" | "k8s.service.uid" => service_uid,
                "pod_name" | "k8s_pod_name" | "k8s.pod.name" => path.pod,
                "uid" | "pod_uid" | "k8s_pod_uid" | "k8s.pod.uid" => path.pod_uid,
                "node_uid" | "k8s_node_uid" | "k8s.node.uid" => path.node_uid,
                "deployment_uid" | "k8s_deployment_uid" | "k8s.deployment.uid" => {
                    path.deployment_uid
                }
                "replicaset_uid" | "replica_set_uid" | "k8s_replicaset_uid"
                | "k8s.replicaset.uid" => path.replica_set_uid,
                _ => return true,
            };
            consistent = value == expected;
            consistent
        });
        if exhausted {
            return Err(Exceeded(Limit::InputBytes));
        }
        if !found {
            return Err(Unavailable);
        }
        Ok(consistent)
    }
}

// The resolver split the interval at every placement boundary. Expect one
// coverage row and at most one path, with exactly the same clipped bounds.
fn verify_path(
    graph: &ContextGraph<'_>,
    window: TimeRange,
    path: PodPlacement<'_>,
) -> Result<Evidence> {
    let [coverage] = graph.resolution_coverage.as_slice() else {
        return Err(ConflictingHistory);
    };
    if coverage.window != window {
        return Err(ConflictingHistory);
    }
    match (coverage.kind, graph.paths.as_slice()) {
        (CoverageKind::MissingIdentity, []) => Ok(Evidence::NoMatchingSeries),
        (CoverageKind::NoObservation, []) => Ok(Evidence::NoCommittedSample),
        (CoverageKind::Witnessed, [observed]) => {
            let [None, None, Some(index)] = observed.edges else {
                return Err(ConflictingHistory);
            };
            let edge = graph.edges.get(index).ok_or(ConflictingHistory)?;
            let point = observed.observation;
            if observed.valid != window
                || edge.valid != window
                || edge.relation != Relation::RunsOn
                || graph.entities.get(edge.from).map(|e| e.identity)
                    != Some(Entity::Pod(path.pod_uid))
                || graph.entities.get(edge.to).map(|e| e.identity)
                    != Some(Entity::Node(path.node_uid))
                || !(window.min_ts..=window.max_ts).contains(&point.timestamp_ms)
            {
                return Err(ConflictingHistory);
            }
            Ok(Evidence::Witnessed {
                timestamp_ms: point.timestamp_ms,
                series_id: point.series_id,
            })
        }
        _ => Err(ConflictingHistory),
    }
}

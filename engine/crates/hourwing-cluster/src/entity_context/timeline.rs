// SPDX-License-Identifier: Apache-2.0
//! Opt-in, read-only Pod timelines on a single committed tablet. A Deployment
//! selects from the issuer's bounded roster, never from aliases or a directory
//! scan. Coverage is limited to those UIDs.
//!
//! A path supplies one real point per placement version. Request a one-ms
//! window for an exact alert instant. Neither the path nor a change between
//! reads says anything about scrape continuity or the time of a mutation.

use super::{
    ContextBudget, ContextError, ContextGraph, ContextQuery, CoverageKind, Direction,
    EntityContext, Limit, Mode, Observation, ObservedPath,
};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::entity_events::{
    ChangeKind, PodChange, PodHistory, PodQuery, PodVersion,
};
use hourwing_tablet_contract::series::entity::{Entity, EntityHistory, EntityScope};
use hourwing_tablet_contract::{Clock, ReadWatermark, TabletId, TimeRange};
use hourwing_tablet_store::PersistentTabletPool;
use std::mem::size_of;
use std::time::{Duration, Instant};

pub mod revision;

type Result<T> = std::result::Result<T, ContextError>;

/// One context read, a left-boundary lookup, observations and changes per
/// Pod, plus one lookup at each witness. Exhaustion is a fanout error.
pub const MAX_CALLS: usize = 1024;

/// Configured by the trusted host, independently of the request.
#[derive(Clone, Copy)]
pub struct TimelineGrant<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub metric: &'a str,
    pub window: TimeRange,
    pub allowed_pods: &'a [&'a str],
    pub allowed_nodes: &'a [&'a str],
}

#[derive(Clone, Copy, Debug)]
pub enum TimelineAnchor<'a> {
    /// Deployment → ReplicaSet → Pod requires two hops. Versions belonging
    /// to other Deployments do not establish coverage for this anchor.
    Deployment(&'a str),
    /// Each requested UID is its own root. No sibling expansion.
    Pods(&'a [&'a str]),
}

#[derive(Clone, Copy, Debug)]
pub struct TimelineQuery<'a> {
    pub anchor: TimelineAnchor<'a>,
    /// Inclusive, at most 24 hours and contained in the registered grant.
    pub window: TimeRange,
    /// Complete requires certified intervals, matching series and known
    /// phase on every witness. A successful empty sample read is complete.
    pub mode: Mode,
    /// Shared across all UIDs. Opaque reader costs are partitioned in
    /// advance, so a hot UID can exhaust its share before the global cap.
    pub budget: ContextBudget,
    pub max_calls: usize,
}

/// Do not echo arbitrary status strings, labels or aliases in evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    Pending,
    Running,
    Succeeded,
    Failed,
    Unknown,
}

fn phase(version: PodVersion<'_>) -> Option<Phase> {
    match version.attributes.phase? {
        "Pending" => Some(Phase::Pending),
        "Running" => Some(Phase::Running),
        "Succeeded" => Some(Phase::Succeeded),
        "Failed" => Some(Phase::Failed),
        "Unknown" => Some(Phase::Unknown),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Evidence<'a> {
    /// No certified attributes for this UID and anchor here.
    UnknownAttributes,
    /// Certified version but no visible, identity-compatible metric series.
    NoSeries,
    /// A selected version with no non-stale sample in the clipped interval.
    NoSample,
    /// State at the original committed timestamp only. Missing phase stays
    /// unknown even if there was a phase in a nearby read.
    Witnessed {
        point: Observation,
        phase: Option<Phase>,
        deployment_uid: Option<&'a str>,
        replica_set_uid: Option<&'a str>,
        node_uid: Option<&'a str>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Interval<'a> {
    pub window: TimeRange,
    pub evidence: Evidence<'a>,
}

/// A read is evidence of what was observed, never a validity interval.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reading<'a> {
    pub bounds: TimeRange,
    pub pod_uid: &'a str,
    pub phase: Option<Phase>,
}

/// Returned at both authorized UIDs for reuse. Only phase differences and
/// the fact of name/socket reuse are projected. No raw before/after objects.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Change<'a> {
    pub kind: ChangeKind,
    pub before: Reading<'a>,
    pub after: Reading<'a>,
    pub skipped_snapshots: bool,
}

#[derive(Debug, Eq, PartialEq)]
pub struct PodTimeline<'a> {
    pub pod_uid: &'a str,
    /// Gap-free partition, inclusive milliseconds, in ascending order.
    pub intervals: Vec<Interval<'a>>,
    /// Ordered by completion of the later read. The earlier read may predate
    /// the query, but both reads must be fully inside the grant.
    pub changes: Vec<Change<'a>>,
}

impl PodTimeline<'_> {
    pub fn truncated(&self) -> bool {
        self.intervals.iter().any(|interval| {
            matches!(
                interval.evidence,
                Evidence::UnknownAttributes
                    | Evidence::NoSeries
                    | Evidence::Witnessed { phase: None, .. }
            )
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct Timeline<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub metric: &'a str,
    pub deployment_uid: Option<&'a str>,
    pub window: TimeRange,
    pub pods: Vec<PodTimeline<'a>>,
}

impl Timeline<'_> {
    pub fn truncated(&self) -> bool {
        self.pods.iter().any(PodTimeline::truncated)
    }

    pub fn truncation_reason(&self) -> Option<ContextError> {
        self.truncated().then_some(ContextError::MissingIdentity)
    }
}

struct Source<'a> {
    grant: TimelineGrant<'a>,
    context: EntityContext<'a>,
    history: &'a PodHistory,
}

#[derive(Default)]
pub struct EntityTimeline<'a>(Option<Source<'a>>);

fn valid_uid(uid: &str) -> bool {
    (1..=253).contains(&uid.len())
        && uid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_'))
}

fn check_roster(pods: &[&str]) -> Result<()> {
    if pods.len() > ContextBudget::MAX.max_fanout {
        return Err(ContextError::Budget(Limit::Fanout));
    }
    if pods.is_empty()
        || pods
            .iter()
            .enumerate()
            .any(|(i, uid)| !valid_uid(uid) || pods[..i].contains(uid))
    {
        return Err(ContextError::InvalidInput);
    }
    Ok(())
}

impl<'a> EntityTimeline<'a> {
    /// Both indexes MUST come from the same trusted capture (e.g. one
    /// import_history call). They do not carry an authenticated capture ID.
    pub fn register(
        grant: TimelineGrant<'a>,
        placements: &'a EntityHistory,
        history: &'a PodHistory,
    ) -> Result<Self> {
        if grant.window.min_ts > grant.window.max_ts
            || grant.metric.is_empty()
            || grant.metric.len() > 255
        {
            return Err(ContextError::InvalidInput);
        }
        check_roster(grant.allowed_pods)?;
        let context = EntityContext::register(grant.owner, placements, grant.allowed_nodes)?;
        Ok(Self(Some(Source {
            grant,
            context,
            history,
        })))
    }

    /// The immutable pool borrow spans all UID queries. Any failure,
    /// including a changed watermark, discards the whole result.
    pub fn query<'q, F: Fs, C: Clock>(
        &'q self,
        caller: EntityScope<'_>,
        pool: &PersistentTabletPool<F, C>,
        request: TimelineQuery<'q>,
    ) -> Result<Timeline<'q>> {
        let started = Instant::now();
        let source = self.0.as_ref().ok_or(ContextError::Disabled)?;
        let grant = source.grant;
        if caller != grant.owner || !grant.window.contains_range(request.window) {
            return Err(ContextError::Forbidden);
        }
        if request.window.min_ts > request.window.max_ts {
            return Err(ContextError::InvalidInput);
        }
        let (deployment_uid, roster) = match request.anchor {
            TimelineAnchor::Deployment(uid) => {
                if !valid_uid(uid) {
                    return Err(ContextError::InvalidInput);
                }
                if request.budget.max_hops < 2 {
                    return Err(ContextError::Budget(Limit::Hops));
                }
                (Some(uid), grant.allowed_pods)
            }
            TimelineAnchor::Pods(pods) => {
                check_roster(pods)?;
                if !pods.iter().all(|p| grant.allowed_pods.contains(p)) {
                    return Err(ContextError::Forbidden);
                }
                (None, pods)
            }
        };
        let mut limits = Limits::new(request, roster.len(), started)?;
        let header = grant.owner.namespace.len()
            + grant.owner.cluster.map_or(0, str::len)
            + grant.metric.len()
            + deployment_uid.map_or(0, str::len);
        charge(
            &mut limits.output,
            size_of::<Timeline<'_>>() + header,
            Limit::OutputBytes,
        )?;
        let mut watermark = None;
        let mut pods = Vec::new();
        for &pod_uid in roster {
            let graph = source.context.query(
                caller,
                pool,
                ContextQuery {
                    tablet: grant.tablet,
                    anchor: Entity::Pod(pod_uid),
                    metric: grant.metric,
                    window: request.window,
                    direction: if deployment_uid.is_some() && request.budget.max_hops == 2 {
                        Direction::Upstream
                    } else {
                        Direction::Both
                    },
                    mode: Mode::Explore,
                    budget: limits.context_budget()?,
                },
            )?;
            if watermark
                .replace(graph.watermark)
                .is_some_and(|old| old != graph.watermark)
            {
                return Err(ContextError::Unavailable);
            }
            limits.account_graph(&graph, deployment_uid.is_some())?;
            let selection = Selection {
                grant,
                roster,
                deployment_uid,
                pod_uid,
                window: request.window,
            };
            let pod = selection.join(source.history, &graph, &mut limits)?;
            if request.mode == Mode::Complete && pod.truncated() {
                return Err(ContextError::MissingIdentity);
            }
            limits.emit(&mut pods, pod, pod_uid.len())?;
        }
        limits.check()?;
        Ok(Timeline {
            owner: grant.owner,
            tablet: grant.tablet,
            watermark: watermark.ok_or(ContextError::InvalidInput)?,
            metric: grant.metric,
            deployment_uid,
            window: request.window,
            pods,
        })
    }
}

fn charge(remaining: &mut usize, count: usize, limit: Limit) -> Result<()> {
    *remaining = remaining
        .checked_sub(count)
        .ok_or(ContextError::Budget(limit))?;
    Ok(())
}

// ContextQuery does not return its sample or allocation counters. Partition
// those allowances up front instead of replenishing them for every UID. The
// context readers get half of input/output. History calls and the final
// projection get the other halves. Unused shares cannot fund another read.
struct Limits {
    started: Instant,
    calls: usize,
    context: ContextBudget,
    extra_samples: usize,
    output: usize,
    fanout: [usize; 4],
}

impl Limits {
    fn new(request: TimelineQuery<'_>, count: usize, started: Instant) -> Result<Self> {
        let max = ContextBudget::MAX;
        let mut context = request.budget;
        if context.max_hops > max.max_hops {
            return Err(ContextError::Budget(Limit::Hops));
        }
        if matches!(request.anchor, TimelineAnchor::Deployment(_)) {
            context.max_hops = 2; // internal read is rooted at the Pod
        }
        context.max_entities = context.max_entities.min(max.max_entities);
        context.max_edges = context.max_edges.min(max.max_edges);
        context.max_fanout = context.max_fanout.min(max.max_fanout);
        if count > context.max_entities {
            return Err(ContextError::Budget(Limit::Entities));
        }
        let calls = request.max_calls.min(MAX_CALLS);
        if count > context.max_fanout || 4 * count > calls {
            return Err(ContextError::Budget(Limit::Fanout));
        }
        let samples = context.max_samples.min(max.max_samples);
        context.max_samples = samples / count;
        context.max_input_bytes = context.max_input_bytes.min(max.max_input_bytes) / 2 / count;
        let output = context.max_output_bytes.min(max.max_output_bytes) / 2;
        context.max_output_bytes = output / count;
        context.timeout = context.timeout.min(max.timeout);
        Ok(Self {
            started,
            calls,
            context,
            extra_samples: samples % count,
            output,
            fanout: [context.max_fanout; 4],
        })
    }

    fn check(&self) -> Result<Duration> {
        self.context
            .timeout
            .checked_sub(self.started.elapsed())
            .filter(|t| !t.is_zero())
            .ok_or(ContextError::Budget(Limit::Timeout))
    }

    // Count borrowed strings on every occurrence and all reserved vector
    // slots. Bound the requested growth before allocating any memory.
    fn emit<T>(&mut self, rows: &mut Vec<T>, row: T, strings: usize) -> Result<()> {
        charge(&mut self.output, strings, Limit::OutputBytes)?;
        let old = rows.capacity();
        if rows.len() == old {
            let slots = self.output / size_of::<T>();
            if slots == 0 {
                return Err(ContextError::Budget(Limit::OutputBytes));
            }
            rows.try_reserve_exact(old.max(1).min(slots))
                .map_err(|_| ContextError::Budget(Limit::OutputBytes))?;
            charge(
                &mut self.output,
                (rows.capacity() - old) * size_of::<T>(),
                Limit::OutputBytes,
            )?;
        }
        rows.push(row);
        Ok(())
    }

    fn context_budget(&mut self) -> Result<ContextBudget> {
        charge(&mut self.calls, 1, Limit::Fanout)?;
        let extra = usize::from(self.extra_samples > 0);
        self.extra_samples -= extra;
        Ok(ContextBudget {
            max_samples: self.context.max_samples + extra,
            timeout: self.check()?,
            ..self.context
        })
    }

    fn account_graph(&mut self, graph: &ContextGraph<'_>, deployment: bool) -> Result<()> {
        self.check()?;
        charge(
            &mut self.context.max_entities,
            graph.entities.len().max(1),
            Limit::Entities,
        )?;
        charge(&mut self.context.max_edges, graph.edges.len(), Limit::Edges)?;
        for entity in &graph.entities {
            let hop = if deployment {
                match entity.identity {
                    Entity::Deployment(_) => 0,
                    Entity::ReplicaSet(_) => 1,
                    Entity::Pod(_) => 2,
                    Entity::Node(_) => 3,
                    _ => return Err(ContextError::ConflictingHistory),
                }
            } else {
                entity.hops
            };
            if hop != 0 {
                charge(&mut self.fanout[hop], 1, Limit::Fanout)?;
            }
        }
        // Reserve all remaining history calls for this Pod before making any.
        charge(&mut self.calls, 3 + graph.paths.len(), Limit::Fanout)
    }
}

struct Selection<'a> {
    grant: TimelineGrant<'a>,
    roster: &'a [&'a str],
    deployment_uid: Option<&'a str>,
    pod_uid: &'a str,
    window: TimeRange,
}

impl<'a> Selection<'a> {
    fn includes(&self, version: PodVersion<'_>) -> bool {
        self.deployment_uid
            .is_none_or(|uid| uid == version.attributes.deployment_uid)
    }

    fn change(&self, change: PodChange<'a>) -> Option<Change<'a>> {
        let project = |version: PodVersion<'a>| {
            (self.roster.contains(&version.pod_uid)
                && self.includes(version)
                && self.grant.window.contains_range(version.read))
            .then(|| Reading {
                bounds: version.read,
                pod_uid: version.pod_uid,
                phase: phase(version),
            })
        };
        let before = project(change.before)?;
        let after = project(change.after)?;
        // A hidden node/alias-only difference must not leak via an event.
        if change.kind == ChangeKind::Attributes && before.phase == after.phase {
            return None;
        }
        Some(Change {
            kind: change.kind,
            before,
            after,
            skipped_snapshots: change.skipped_snapshots,
        })
    }

    fn witness(
        &self,
        graph: &ContextGraph<'a>,
        path: &ObservedPath,
        version: PodVersion<'a>,
    ) -> Result<Evidence<'a>> {
        if graph.entities.first().map(|e| e.identity) != Some(Entity::Pod(self.pod_uid))
            || version.owner != self.grant.owner
            || version.pod_uid != self.pod_uid
        {
            return Err(ContextError::ConflictingHistory);
        }
        // Project only targets actually traversed by the authorized query.
        // Never substitute an unprojected field from the snapshot.
        let target = |slot: usize, expected: Entity<&'a str>| {
            let Some(index) = path.edges[slot] else {
                return Ok(None);
            };
            let edge = graph.edges[index];
            let identity = graph.entities[edge.to].identity;
            if edge.valid != path.valid || identity != expected {
                return Err(ContextError::ConflictingHistory);
            }
            match identity {
                Entity::Deployment(uid) | Entity::ReplicaSet(uid) | Entity::Node(uid) => {
                    Ok(Some(uid))
                }
                _ => Err(ContextError::ConflictingHistory),
            }
        };
        let attrs = version.attributes;
        Ok(Evidence::Witnessed {
            point: path.observation,
            phase: phase(version),
            deployment_uid: target(0, Entity::Deployment(attrs.deployment_uid))?,
            replica_set_uid: target(1, Entity::ReplicaSet(attrs.replica_set_uid))?,
            node_uid: target(2, Entity::Node(attrs.node_uid))?,
        })
    }

    fn join(
        &self,
        history: &'a PodHistory,
        graph: &ContextGraph<'a>,
        limits: &mut Limits,
    ) -> Result<PodTimeline<'a>> {
        // One share each for observations, changes and all the point lookups.
        let query = PodQuery {
            owner: self.grant.owner,
            pod_uid: self.pod_uid,
            max_bytes: limits.context.max_input_bytes / 3,
        };
        let point_query = PodQuery {
            max_bytes: query.max_bytes / (1 + graph.paths.len()),
            ..query
        };
        let left = history.at(point_query, self.window.min_ts)?;
        limits.check()?;
        let reads = history.observations(query, self.window)?;
        limits.check()?;
        let mut pod = PodTimeline {
            pod_uid: self.pod_uid,
            intervals: Vec::new(),
            changes: Vec::new(),
        };
        let mut cursor = self.window.min_ts;
        let mut paths = graph.paths.iter();
        // A certified read may precede the query. A read completing exactly
        // at the left boundary is already in observations.
        let prior = left.filter(|v| v.read.max_ts < cursor);
        for version in prior.into_iter().chain(reads) {
            limits.check()?;
            let Some(until) = version.valid_until_ms else {
                continue;
            };
            let window = TimeRange {
                min_ts: version.read.max_ts.max(self.window.min_ts),
                max_ts: (until - 1).min(self.window.max_ts),
            };
            if cursor < window.min_ts {
                pod.gap(cursor, window.min_ts - 1, graph, limits)?;
            }
            let evidence = match coverage(graph, window)? {
                CoverageKind::MissingIdentity => Evidence::NoSeries,
                CoverageKind::NoObservation => Evidence::NoSample,
                CoverageKind::Witnessed => {
                    let path = paths.next().ok_or(ContextError::ConflictingHistory)?;
                    let ts = path.observation.timestamp_ms;
                    if path.valid != window
                        || !(window.min_ts..=window.max_ts).contains(&ts)
                        || history.at(point_query, ts)? != Some(version)
                    {
                        return Err(ContextError::ConflictingHistory);
                    }
                    self.witness(graph, path, version)?
                }
            };
            let evidence = if self.includes(version) {
                evidence
            } else {
                Evidence::UnknownAttributes
            };
            pod.record(window, evidence, limits)?;
            cursor = until;
        }
        if cursor <= self.window.max_ts {
            pod.gap(cursor, self.window.max_ts, graph, limits)?;
        }
        if paths.next().is_some() {
            return Err(ContextError::ConflictingHistory);
        }
        limits.check()?;
        for change in history.changes(query, self.window)? {
            limits.check()?;
            if let Some(change) = self.change(change) {
                let bytes = change.before.pod_uid.len() + change.after.pod_uid.len();
                limits.emit(&mut pod.changes, change, bytes)?;
            }
        }
        Ok(pod)
    }
}

// Only a single-UID query can be used here. Its coverage may coalesce
// neighboring versions, but cannot split a version from the same capture.
fn coverage(graph: &ContextGraph<'_>, window: TimeRange) -> Result<CoverageKind> {
    let rows = &graph.resolution_coverage;
    let i = rows.partition_point(|row| row.window.max_ts < window.min_ts);
    rows.get(i)
        .filter(|row| row.window.contains_range(window))
        .map(|row| row.kind)
        .ok_or(ContextError::ConflictingHistory)
}

impl<'a> PodTimeline<'a> {
    fn gap(
        &mut self,
        min_ts: i64,
        max_ts: i64,
        graph: &ContextGraph<'_>,
        limits: &mut Limits,
    ) -> Result<()> {
        let window = TimeRange { min_ts, max_ts };
        if coverage(graph, window)? != CoverageKind::MissingIdentity {
            return Err(ContextError::ConflictingHistory);
        }
        self.record(window, Evidence::UnknownAttributes, limits)
    }

    fn record(
        &mut self,
        window: TimeRange,
        evidence: Evidence<'a>,
        limits: &mut Limits,
    ) -> Result<()> {
        if evidence == Evidence::UnknownAttributes {
            if let Some(last) = self
                .intervals
                .last_mut()
                .filter(|row| row.evidence == evidence)
            {
                last.window.max_ts = window.max_ts;
                return Ok(());
            }
        }
        let bytes = match evidence {
            Evidence::Witnessed {
                deployment_uid,
                replica_set_uid,
                node_uid,
                ..
            } => [deployment_uid, replica_set_uid, node_uid]
                .into_iter()
                .flatten()
                .map(str::len)
                .sum(),
            _ => 0,
        };
        limits.emit(&mut self.intervals, Interval { window, evidence }, bytes)
    }
}

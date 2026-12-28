// SPDX-License-Identifier: Apache-2.0
//! Offline, opt-in read of one Pod metric on one local tablet. The host
//! authenticates the grant independently of both captures. See the sibling
//! importers for the continuous coverage and binding evidence required.
//! Reported membership (including unready endpoints) cannot establish which
//! Pod served a request or what share of traffic it received.

#[path = "metrics/backend_health.rs"]
pub mod backend_health;
#[path = "metrics/counters.rs"]
pub mod counters;
#[path = "metrics/latency.rs"]
pub mod latency;
#[path = "../kube_entity_history/import.rs"]
pub mod pods;
#[path = "../kube_service_watch/import.rs"]
mod service_watch;
#[path = "metrics/watch.rs"]
pub mod watch;

use hourwing_faultfs::Fs;
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{
    Clock, OriginSeq, ReadWatermark, SampleValue, ScopeId, SeriesDef, SeriesId, TabletId,
    TabletRole, TimeRange,
};
use hourwing_tablet_store::PersistentTabletPool;
use serde::Serialize;
use service_watch::history::{self, Membership, ServiceHistory};
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    InvalidInput,
    Forbidden,
    Budget,
    Unavailable,
}

impl From<EntityError> for Error {
    fn from(error: EntityError) -> Self {
        match error {
            EntityError::Budget => Self::Budget,
            EntityError::ScopeMismatch => Self::Forbidden,
            EntityError::InvalidInput | EntityError::AmbiguousHistory => Self::InvalidInput,
            EntityError::PostingUnavailable | EntityError::Storage(_) => Self::Unavailable,
        }
    }
}

/// Permission for all series of one exact Pod metric. Each Service UID
/// authorizes its own set of Pod UIDs, even when the name and VIP survive.
/// Only the requested time bounds come from the end user.
pub struct Grant<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub window: TimeRange,
    pub service: &'a str,
    pub tcp_vip: SocketAddr,
    pub generations: BTreeMap<&'a str, BTreeSet<&'a str>>,
    pub metric: &'a str,
}

/// Per-set fanout, then cumulative pin and sample limits for the entire read.
/// Half the byte budget is for result buffers. Split the rest between the
/// membership plan and one transient lookup/selection. Import indexes, the
/// caller's grant and the store's pin, per-series decode and cache are separate.
/// Deadlines are cooperative across synchronous storage and index calls.
#[derive(Clone, Copy)]
pub struct Budget {
    pub max_endpoints: usize,
    pub max_queries: usize,
    pub max_points: usize,
    pub max_bytes: usize,
    pub timeout: Duration,
}

impl Budget {
    pub const MAX: Self = Self {
        max_endpoints: 128,
        max_queries: 1024,
        max_points: 65_536,
        max_bytes: 16 << 20,
        timeout: Duration::from_secs(5),
    };
}

#[derive(Debug, PartialEq, Serialize)]
pub struct Report<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub service: &'a str,
    pub tcp_vip: SocketAddr,
    pub metric: &'a str,
    pub segments: Vec<Segment<'a>>,
}

#[derive(Debug, PartialEq, Serialize)]
pub struct Segment<'a> {
    pub from_ms: i64,
    pub until_ms: i64,
    #[serde(flatten)]
    pub membership: Members<'a>,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Members<'a> {
    Unknown,
    Known {
        service_uid: &'a str,
        inferred_via: &'static str,
        /// Empty only for a witnessed empty set.
        backends: Vec<Backend<'a>>,
    },
}

#[derive(Debug, PartialEq, Serialize)]
pub struct Backend<'a> {
    pub pod_uid: &'a str,
    #[serde(flatten)]
    pub evidence: Evidence,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(tag = "evidence", content = "samples", rename_all = "snake_case")]
pub enum Evidence {
    /// No usable committed scalar in this interval on the selected tablet.
    Missing,
    Observed(Vec<Point>),
}

#[derive(Debug, PartialEq, Serialize)]
pub struct Point {
    pub timestamp_ms: i64,
    pub series_id: SeriesId,
    pub origin: OriginSeq,
    pub value: f64,
}

impl<'a> Report<'a> {
    /// Outside the request returns None. Inside it, preserve even unknowns.
    pub fn at(&self, ms: i64) -> Option<&Members<'a>> {
        let i = self.segments.partition_point(|s| s.until_ms <= ms);
        let segment = self.segments.get(i)?;
        (ms >= segment.from_ms).then_some(&segment.membership)
    }
}

impl Backend<'_> {
    /// Exact millisecond within this segment. An empty slice is missing
    /// evidence. No lookback, zero filling or aggregation across series.
    pub fn at(&self, ms: i64) -> &[Point] {
        let Evidence::Observed(points) = &self.evidence else {
            return &[];
        };
        let start = points.partition_point(|p| p.timestamp_ms < ms);
        let end = points.partition_point(|p| p.timestamp_ms <= ms);
        &points[start..end]
    }
}

pub struct ServiceMetrics<'a> {
    owner: EntityScope<'a>,
    services: ServiceHistory<'a>,
    pods: PodHistory,
    paths: EntityHistory,
}

impl<'a> ServiceMetrics<'a> {
    /// Build both Pod indexes from the very same validated observations.
    pub fn import(owner: EntityScope<'a>, services: &[u8], snapshots: &[u8]) -> Result<Self> {
        if owner.scope.is_reserved() {
            return Err(Error::Forbidden);
        }
        let services = ServiceHistory::import(owner, services)?;
        let bytes = 8 << 20;
        let (paths, pods) = pods::import_history(owner, snapshots, bytes, Some(bytes)).map_err(
            |error| match error {
                pods::Error::Entity(e) => Error::from(e),
                _ => Error::InvalidInput,
            },
        )?;
        Ok(Self {
            owner,
            services,
            pods: pods.ok_or(Error::InvalidInput)?,
            paths,
        })
    }

    fn plan(
        &self,
        grant: &Grant<'_>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
        meter: &Meter,
    ) -> Result<Vec<history::Segment<'_>>> {
        self.plan_for(&[grant], [from_ms, until_ms], budget, meter)
    }

    // Resolve the VIP once, then require each metric grant independently
    // to cover the entire plan, including its last generation.
    fn plan_for(
        &self,
        grants: &[&Grant<'_>],
        [from_ms, until_ms]: [i64; 2],
        budget: Budget,
        meter: &Meter,
    ) -> Result<Vec<history::Segment<'_>>> {
        let window = TimeRange::half_open(from_ms, until_ms).map_err(|_| Error::InvalidInput)?;
        let first = grants.first().ok_or(Error::InvalidInput)?;
        for grant in grants {
            if grant.owner != self.owner
                || grant.tablet != first.tablet
                || grant.service != first.service
                || grant.tcp_vip != first.tcp_vip
                || !grant.window.contains_range(window)
                || grant.generations.is_empty()
            {
                return Err(Error::Forbidden);
            }
            if !grant.tablet.is_valid() || grant.service.is_empty() || !metric_name(grant.metric) {
                return Err(Error::InvalidInput);
            }
        }
        if until_ms.saturating_sub(from_ms) > 86_400_000 {
            return Err(Error::Budget);
        }
        let plan = self.services.query(
            first.owner,
            &self.pods,
            first.tcp_vip,
            from_ms,
            until_ms,
            history::Budget {
                max_fanout: budget.max_endpoints.min(Budget::MAX.max_endpoints),
                // The resolver charges every output segment, slice and
                // backend as an item. Allow for geometric Vec growth.
                max_items: meter.workspace / (2 * size_of::<history::Segment<'_>>()),
                lookup_bytes: meter.workspace,
                timeout: meter.remaining()?,
            },
        )?;
        let mut queries = 0;
        for segment in &plan {
            meter.remaining()?;
            if let Membership::Known(set) = &segment.membership {
                for grant in grants {
                    let allowed = grant
                        .generations
                        .get(set.service_uid)
                        .ok_or(Error::Forbidden)?;
                    if set.service != grant.service
                        || set.backends.iter().any(|p| !allowed.contains(p.pod_uid))
                    {
                        return Err(Error::Forbidden);
                    }
                }
                queries += set.backends.len();
            }
        }
        if queries > budget.max_queries.min(Budget::MAX.max_queries) {
            return Err(Error::Budget);
        }
        Ok(plan)
    }

    /// Check every generation and member before accessing storage. A denial,
    /// failed read or exhausted budget discards the entire result.
    pub fn read<'q, F: Fs, C: Clock>(
        &'q self,
        grant: &Grant<'q>,
        pool: &PersistentTabletPool<F, C>,
        from_ms: i64,
        until_ms: i64,
        budget: Budget,
    ) -> Result<Report<'q>> {
        let mut meter = Meter::new(budget);
        let plan = self.plan(grant, from_ms, until_ms, budget, &meter)?;
        meter.remaining()?;
        let watermark = Self::watermark(pool, grant.tablet)?;
        self.read_planned(
            grant,
            pool,
            &plan,
            [from_ms, until_ms],
            watermark,
            &mut meter,
        )
    }

    // An immutable pool borrow covers every pin. Each visitor consumes
    // its view, so reuse the same committed fence and one exact interval.
    fn watermark<F: Fs, C: Clock>(
        pool: &PersistentTabletPool<F, C>,
        tablet: TabletId,
    ) -> Result<ReadWatermark> {
        let fence = pool
            .tablet_fence_state(tablet)
            .map_err(|_| Error::Unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(Error::Unavailable);
        }
        Ok(ReadWatermark::new(
            fence.installed_epoch,
            fence.committed_seq,
        ))
    }

    fn read_planned<'q, F: Fs, C: Clock>(
        &self,
        grant: &Grant<'q>,
        pool: &PersistentTabletPool<F, C>,
        plan: &[history::Segment<'q>],
        [start_ms, end_ms]: [i64; 2],
        watermark: ReadWatermark,
        meter: &mut Meter,
    ) -> Result<Report<'q>>
    where
        'a: 'q,
    {
        let mut segments = Vec::new();
        meter.reserve(&mut segments, plan.len())?;
        for segment in plan {
            // Adjacent reads may share a membership segment. Clip even
            // unknown or empty sets, and only pin this window's samples.
            let from_ms = segment.from_ms.max(start_ms);
            let until_ms = segment.until_ms.min(end_ms);
            let membership = match &segment.membership {
                Membership::Unknown => Members::Unknown,
                Membership::Known(set) => {
                    let range =
                        TimeRange::half_open(from_ms, until_ms).map_err(|_| Error::InvalidInput)?;
                    let mut backends = Vec::new();
                    meter.reserve(&mut backends, set.backends.len())?;
                    for backend in &set.backends {
                        let evidence = self.scan(
                            pool,
                            grant,
                            watermark,
                            range,
                            (set.service_uid, *backend),
                            meter,
                        )?;
                        backends.push(Backend {
                            pod_uid: backend.pod_uid,
                            evidence,
                        });
                    }
                    Members::Known {
                        service_uid: set.service_uid,
                        inferred_via: set.inferred_via,
                        backends,
                    }
                }
            };
            segments.push(Segment {
                from_ms,
                until_ms,
                membership,
            });
        }
        meter.remaining()?;
        Ok(Report {
            scope: self.owner.scope,
            cluster: self.owner.cluster.ok_or(Error::InvalidInput)?,
            namespace: self.owner.namespace,
            tablet: grant.tablet,
            watermark,
            service: grant.service,
            tcp_vip: grant.tcp_vip,
            metric: grant.metric,
            segments,
        })
    }

    fn scan<F: Fs, C: Clock>(
        &self,
        pool: &PersistentTabletPool<F, C>,
        grant: &Grant<'_>,
        watermark: ReadWatermark,
        range: TimeRange,
        (service_uid, backend): (&str, history::Backend<'_>),
        meter: &mut Meter,
    ) -> Result<Evidence> {
        meter.remaining()?;
        let query = EntityQuery {
            entity: Entity::Pod(backend.pod_uid),
            metric: grant.metric,
            labels: &[],
            max_bytes: meter.workspace,
        };
        let view = pool
            .open_selected_read_view(grant.tablet, grant.owner.scope, watermark, &[range])
            .map_err(|_| Error::Unavailable)?;
        meter.remaining()?;
        let mut points = Vec::new();
        view.visit_entity_series(&self.paths, query, |path, def, row| {
            meter.remaining()?;
            meter.points = meter.points.checked_sub(1).ok_or(EntityError::Budget)?;
            if path.owner != grant.owner
                || def.scope_id != grant.owner.scope
                || path.pod_uid != backend.pod_uid
                || path.pod != backend.pod
                || path.instance.parse::<SocketAddr>() != Ok(backend.instance)
                || !consistent_uids(path, service_uid, def)
            {
                return Err(EntityError::ScopeMismatch);
            }
            if row.series_id != def.series_id
                || !row.origin.is_visible_at(watermark)
                || !(range.min_ts..=range.max_ts).contains(&row.timestamp_ms)
            {
                return Err(EntityError::AmbiguousHistory);
            }
            let value = match row.value {
                SampleValue::Float(v) if v.to_bits() == hourwing_promql::STALE_NAN => return Ok(()),
                SampleValue::Histogram(h) if h.is_stale() => return Ok(()),
                SampleValue::Float(v) if v.is_finite() => v,
                _ => return Err(EntityError::InvalidInput),
            };
            if points.len() == points.capacity() {
                let extra = points.len().max(1);
                meter.reserve(&mut points, extra)?;
            }
            points.push(Point {
                timestamp_ms: row.timestamp_ms,
                series_id: row.series_id,
                origin: row.origin,
                value,
            });
            Ok(())
        })?;
        meter.remaining()?;
        if points.is_empty() {
            return Ok(Evidence::Missing);
        }
        points.sort_unstable_by_key(|p| (p.timestamp_ms, p.series_id));
        Ok(Evidence::Observed(points))
    }
}

// EntityQuery already checks the metric, cluster, namespace, pod, optional
// instance and uid/pod_uid. Reject contradictory explicit ownership labels.
fn consistent_uids(path: PodPlacement<'_>, service_uid: &str, def: &SeriesDef) -> bool {
    def.canonical_labels.iter().all(|label| {
        let expected = match label.name.as_str() {
            "k8s.namespace.name" | "k8s_namespace_name" => path.owner.namespace,
            "service_uid" | "k8s_service_uid" | "k8s.service.uid" => service_uid,
            "k8s_pod_uid" | "k8s.pod.uid" => path.pod_uid,
            "deployment_uid" => path.deployment_uid,
            "replicaset_uid" | "replica_set_uid" => path.replica_set_uid,
            "node_uid" | "k8s_node_uid" | "k8s.node.uid" => path.node_uid,
            _ => return true,
        };
        label.value == expected
    })
}

fn metric_name(name: &str) -> bool {
    (1..=255).contains(&name.len())
        && name.bytes().enumerate().all(|(i, b)| {
            b.is_ascii_alphabetic() || matches!(b, b'_' | b':') || (i != 0 && b.is_ascii_digit())
        })
}

struct Meter {
    start: Instant,
    timeout: Duration,
    workspace: usize,
    bytes: usize,
    points: usize,
}

impl Meter {
    fn new(budget: Budget) -> Self {
        let half = budget.max_bytes.min(Budget::MAX.max_bytes) / 2;
        Self {
            start: Instant::now(),
            timeout: budget.timeout.min(Budget::MAX.timeout),
            workspace: half / 2,
            bytes: half,
            points: budget.max_points.min(Budget::MAX.max_points),
        }
    }

    fn remaining(&self) -> std::result::Result<Duration, EntityError> {
        let left = self.timeout.saturating_sub(self.start.elapsed());
        if left.is_zero() {
            return Err(EntityError::Budget);
        }
        Ok(left)
    }

    // Account for both allocations during growth, then release the old one.
    fn reserve<T>(
        &mut self,
        out: &mut Vec<T>,
        extra: usize,
    ) -> std::result::Result<(), EntityError> {
        let old = out.capacity();
        if out.len().saturating_add(extra) > self.bytes / size_of::<T>() {
            return Err(EntityError::Budget);
        }
        out.try_reserve_exact(extra)
            .map_err(|_| EntityError::Budget)?;
        self.bytes = self
            .bytes
            .checked_sub(out.capacity() * size_of::<T>())
            .ok_or(EntityError::Budget)?
            + old * size_of::<T>();
        Ok(())
    }
}

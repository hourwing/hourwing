// SPDX-License-Identifier: Apache-2.0
//! Opt-in query over a decoded OTLP Metrics request and trusted Kubernetes history.
//!
//! Use the authenticated RouteKey's ScopeId and the same verified, intersected
//! placements as for ordinary entity reads. The OTLP resource cannot establish
//! tenancy or extend a placement. Re-run on a new history for late corrections.
//! This reads original points, including their source coordinates, independently
//! of conversion or write success. It neither promotes labels nor relies on the
//! synthetic sample times of `target_info`.
//!
//! Each resource must name `k8s.cluster.name`, `k8s.namespace.name` and
//! `k8s.pod.uid`. Each point's `time_unix_nano` selects one half-open placement
//! interval in milliseconds. Pod name, IP and ownership claims can veto a
//! match. Service identity, instance and self-reported tenant never select it.

use super::entity::{EntityError, EntityHistory, EntityScope, PodPlacement};
use crate::ScopeId;
use hourwing_remote::otlp::{AnyValue, Data, KeyValue, Request, FLAG_NO_RECORDED_VALUE};
use std::mem::size_of;
use std::net::{IpAddr, SocketAddr};

pub mod late;

/// No weaker identifier may turn one of these outcomes into a match.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unresolved {
    MissingTime,
    TimeOutOfRange,
    NoRecordedValue,
    MissingCluster,
    MissingNamespace,
    MissingPodUid,
    InvalidAttribute,
    DuplicateAttribute,
    IssuerMismatch,
    PodUidConflict,
    PodNameConflict,
    PodIpConflict,
    OwnerConflict,
    HistoryGap,
}

/// Zero-based indices in the decoded request. The scope index identifies
/// instrumentation within a resource and is unrelated to tenant ScopeId.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PointResolution<'a> {
    pub resource_index: usize,
    pub scope_index: usize,
    pub metric_index: usize,
    pub point_index: usize,
    pub time_unix_nano: u64,
    pub placement: Result<&'a PodPlacement<'a>, Unresolved>,
}

/// A borrowed index over the exact slice validated by EntityHistory::build.
/// Both UID and name are exclusive within an issuer at any one instant.
struct Index<'a> {
    rows: Vec<&'a PodPlacement<'a>>,
    key: fn(&PodPlacement<'a>) -> &'a str,
}

impl<'a> Index<'a> {
    fn build(
        records: &'a [PodPlacement<'a>],
        key: fn(&PodPlacement<'a>) -> &'a str,
    ) -> Result<Self, EntityError> {
        let mut rows: Vec<&PodPlacement<'a>> = Vec::new();
        rows.try_reserve_exact(records.len())
            .map_err(|_| EntityError::Budget)?;
        rows.extend(records);
        rows.sort_unstable_by_key(|p| (key(p), p.from_ms));
        Ok(Self { rows, key })
    }

    fn at(&self, value: &str, ms: i64) -> Option<&'a PodPlacement<'a>> {
        let end = self
            .rows
            .partition_point(|p| ((self.key)(p), p.from_ms) <= (value, ms));
        let &p = self.rows.get(end.checked_sub(1)?)?;
        ((self.key)(p) == value && p.until_ms.is_none_or(|until| ms < until)).then_some(p)
    }
}

/// Ordinary entity history with two query indexes over its original evidence.
pub struct OtlpEntityHistory<'a> {
    history: EntityHistory,
    owner: EntityScope<'a>,
    by_uid: Index<'a>,
    by_name: Index<'a>,
}

impl<'a> OtlpEntityHistory<'a> {
    /// One explicit cluster and namespace per history. Budget the ordinary
    /// history and both pointer arrays together. Source records stay borrowed.
    pub fn build(
        owner: EntityScope<'a>,
        records: &'a [PodPlacement<'a>],
        max_bytes: usize,
    ) -> Result<Self, EntityError> {
        if owner.cluster.is_none() {
            return Err(EntityError::InvalidInput);
        }
        let index_bytes = records
            .len()
            .checked_mul(2 * size_of::<&PodPlacement<'_>>())
            .ok_or(EntityError::Budget)?;
        let history_bytes = max_bytes
            .checked_sub(index_bytes)
            .ok_or(EntityError::Budget)?;
        let history = EntityHistory::build(owner, records, history_bytes)?;
        Ok(Self {
            history,
            owner,
            by_uid: Index::build(records, |p| p.pod_uid)?,
            by_name: Index::build(records, |p| p.pod)?,
        })
    }

    /// The same validated history for ordinary pinned directory selections.
    pub fn history(&self) -> &EntityHistory {
        &self.history
    }

    /// Return one result per original data point, in wire order. A metric
    /// without points contributes nothing. The caller bounds the source at
    /// decode time. This budget covers all result rows, with no partial prefix.
    pub fn resolve(
        &self,
        scope: ScopeId,
        request: &Request<'_>,
        max_bytes: usize,
    ) -> Result<Vec<PointResolution<'a>>, EntityError> {
        if scope != self.owner.scope {
            return Err(EntityError::ScopeMismatch);
        }
        let limit = max_bytes / size_of::<PointResolution<'_>>();
        let count = request
            .resource_metrics
            .iter()
            .flat_map(|rm| &rm.scope_metrics)
            .flat_map(|sm| &sm.metrics)
            .try_fold(0usize, |n, metric| {
                n.checked_add(metric.data.point_count())
                    .filter(|&total| total <= limit)
                    .ok_or(EntityError::Budget)
            })?;
        let mut out = Vec::new();
        out.try_reserve_exact(count)
            .map_err(|_| EntityError::Budget)?;
        for (resource_index, rm) in request.resource_metrics.iter().enumerate() {
            let resource = Claims::resource(&rm.resource, self.owner);
            for (scope_index, sm) in rm.scope_metrics.iter().enumerate() {
                for (metric_index, metric) in sm.metrics.iter().enumerate() {
                    visit_points(&metric.data, |point_index, time_unix_nano, flags, attrs| {
                        out.push(PointResolution {
                            resource_index,
                            scope_index,
                            metric_index,
                            point_index,
                            time_unix_nano,
                            placement: self.resolve_point(resource, time_unix_nano, flags, attrs),
                        });
                    });
                }
            }
        }
        Ok(out)
    }

    fn resolve_point(
        &self,
        resource: Result<Claims<'_>, Unresolved>,
        nanos: u64,
        flags: u32,
        attributes: &[KeyValue<'_>],
    ) -> Result<&'a PodPlacement<'a>, Unresolved> {
        if nanos == 0 {
            return Err(Unresolved::MissingTime);
        }
        // Match the converter's signed nanoseconds and floor to milliseconds,
        // rejecting a value that would wrap into a negative sample time.
        let ms = i64::try_from(nanos).map_err(|_| Unresolved::TimeOutOfRange)? / 1_000_000;
        if flags & FLAG_NO_RECORDED_VALUE != 0 {
            return Err(Unresolved::NoRecordedValue);
        }
        let resource = resource?;
        let uid = resource.uid.ok_or(Unresolved::MissingPodUid)?;
        let point = Claims::read(attributes, self.owner)?;
        if point.uid.is_some_and(|v| v != uid) {
            return Err(Unresolved::PodUidConflict);
        }
        if resource.pod.zip(point.pod).is_some_and(|(a, b)| a != b) {
            return Err(Unresolved::PodNameConflict);
        }
        let Some(path) = self.by_uid.at(uid, ms) else {
            // A live namesake can prove a conflict, never a positive match.
            if resource
                .pod
                .or(point.pod)
                .is_some_and(|name| self.by_name.at(name, ms).is_some())
            {
                return Err(Unresolved::PodUidConflict);
            }
            return Err(Unresolved::HistoryGap);
        };
        resource.check_path(path)?;
        point.check_path(path)?;
        Ok(path)
    }
}

#[derive(Clone, Copy, Default)]
struct Claims<'a> {
    uid: Option<&'a str>,
    pod: Option<&'a str>,
    ip: Option<&'a str>,
    node: Option<&'a str>,
    replica_set: Option<&'a str>,
    deployment: Option<&'a str>,
}

impl<'a> Claims<'a> {
    /// Only canonical resource keys can supply the anchor. Check presence
    /// before accepting aliases as constraints on either resource or point.
    fn resource(attrs: &'a [KeyValue<'_>], owner: EntityScope<'_>) -> Result<Self, Unresolved> {
        for (key, missing) in [
            ("k8s.cluster.name", Unresolved::MissingCluster),
            ("k8s.namespace.name", Unresolved::MissingNamespace),
            ("k8s.pod.uid", Unresolved::MissingPodUid),
        ] {
            if !attrs.iter().any(|attr| attr.key == key) {
                return Err(missing);
            }
        }
        Self::read(attrs, owner)
    }

    fn read(attrs: &'a [KeyValue<'_>], owner: EntityScope<'_>) -> Result<Self, Unresolved> {
        let mut claims = Self::default();
        let mut cluster = None;
        let mut namespace = None;
        for attr in attrs {
            let field = match attr.key.as_ref() {
                "k8s.cluster.name" | "cluster" | "k8s_cluster_name" => &mut cluster,
                "k8s.namespace.name" | "namespace" | "k8s_namespace_name" => &mut namespace,
                "k8s.pod.uid" | "pod_uid" | "uid" | "k8s_pod_uid" => &mut claims.uid,
                "k8s.pod.name" | "pod" | "k8s_pod_name" => &mut claims.pod,
                "k8s.pod.ip" | "k8s_pod_ip" => &mut claims.ip,
                "k8s.node.uid" | "k8s_node_uid" => &mut claims.node,
                "k8s.replicaset.uid" | "k8s_replicaset_uid" => &mut claims.replica_set,
                "k8s.deployment.uid" | "k8s_deployment_uid" => &mut claims.deployment,
                _ => continue,
            };
            let AnyValue::String(value) = &attr.value else {
                return Err(Unresolved::InvalidAttribute);
            };
            if value.is_empty() || value.chars().any(char::is_whitespace) {
                return Err(Unresolved::InvalidAttribute);
            }
            if field.replace(value.as_ref()).is_some() {
                return Err(Unresolved::DuplicateAttribute);
            }
        }
        if cluster.is_some_and(|c| Some(c) != owner.cluster)
            || namespace.is_some_and(|n| n != owner.namespace)
        {
            return Err(Unresolved::IssuerMismatch);
        }
        Ok(claims)
    }

    fn check_path(&self, path: &PodPlacement<'_>) -> Result<(), Unresolved> {
        if self.pod.is_some_and(|name| name != path.pod) {
            return Err(Unresolved::PodNameConflict);
        }
        if let Some(ip) = self.ip {
            let ip = ip
                .parse::<IpAddr>()
                .map_err(|_| Unresolved::InvalidAttribute)?;
            if path.instance.parse::<SocketAddr>().map(|s| s.ip()) != Ok(ip) {
                return Err(Unresolved::PodIpConflict);
            }
        }
        if self.node.is_some_and(|v| v != path.node_uid)
            || self.replica_set.is_some_and(|v| v != path.replica_set_uid)
            || self.deployment.is_some_and(|v| v != path.deployment_uid)
        {
            return Err(Unresolved::OwnerConflict);
        }
        Ok(())
    }
}

fn visit_points<'a>(data: &Data<'a>, mut visit: impl FnMut(usize, u64, u32, &[KeyValue<'a>])) {
    macro_rules! points {
        ($points:expr) => {
            for (i, p) in $points.iter().enumerate() {
                visit(i, p.time_unix_nano, p.flags, &p.attributes);
            }
        };
    }
    match data {
        Data::Empty => {}
        Data::Gauge(p) | Data::Sum { points: p, .. } => points!(p),
        Data::Histogram { points: p, .. } => points!(p),
        Data::ExponentialHistogram { points: p, .. } => points!(p),
        Data::Summary(p) => points!(p),
    }
}

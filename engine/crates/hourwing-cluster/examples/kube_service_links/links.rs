// SPDX-License-Identifier: Apache-2.0
//! Opt-in, issuer-local planning only. Membership (including unready Pods)
//! comes from certified EndpointSlice inventories and Pod placements. Neither
//! membership nor a sample proves that a request reached any of these Pods.
//! The host supplies the captures, authorized grant and registered bindings.
//! Only time bounds and the choice of signals are request parameters.

#[path = "../kube_flow_history/history.rs"]
mod flow;
#[path = "links/observed.rs"]
mod observed;
#[path = "links/watch.rs"]
pub mod watch;

use flow::services as history;
pub use flow::{pods, Grant as FlowGrant};
use history::{Membership, ServiceHistory};
use hourwing_cluster::entity_links::{
    DataLink, DataLinkBinding, DataLinks, LinkBudget, LinkError, LinkRequest, Signals,
};
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::entity_events::{PodHistory, PodQuery, PodVersion};
use hourwing_tablet_contract::series::entity::{Entity, EntityHistory, EntityQuery, EntityScope};
use hourwing_tablet_contract::{
    Clock, ReadWatermark, ReplicaSeriesDirectory, ScopeId, TabletId, TabletRole, TimeRange,
};
use hourwing_tablet_store::PersistentTabletPool;
use serde::{Serialize, Serializer};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Instant;

type Result<T> = std::result::Result<T, LinkError>;

/// Exact tenant, tablet, Service name, TCP VIP, metric and authorized time.
/// Each Service UID has a separate allow-list. Never union the Pod grants.
pub struct Grant<'a> {
    pub owner: EntityScope<'a>,
    pub tablet: TabletId,
    pub window: TimeRange,
    pub service: &'a str,
    pub tcp_vip: SocketAddr,
    pub generations: BTreeMap<&'a str, BTreeSet<&'a str>>,
    pub metric: &'a str,
}

/// max_items covers history work and rows, max_fanout one endpoint set,
/// lookup_bytes one transient lookup. Queries, samples (including stale
/// winners), emitted links and the cooperative deadline are request-wide.
/// Each Pod interval receives floor(max_samples / queries). A busy interval
/// can exhaust its share even when others have none. Once the link quota is
/// spent, another lookup also fails closed. The persistent indexes and
/// storage reader have separate budgets.
#[derive(Clone, Copy)]
pub struct Budget {
    pub max_fanout: usize,
    pub max_items: usize,
    pub lookup_bytes: usize,
    pub max_queries: usize,
    pub links: LinkBudget,
}

impl Budget {
    pub const MAX: Self = Self {
        max_fanout: 128,
        max_items: history::Budget::MAX.max_items,
        lookup_bytes: 1 << 20,
        max_queries: 1024,
        links: LinkBudget::MAX,
    };
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Plan<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub tablet: TabletId,
    pub watermark: ReadWatermark,
    pub conditions: Vec<Condition<'a>>,
    pub gaps: Vec<Gap<'a>>,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Condition<'a> {
    pub service_uid: &'a str,
    pub inferred_via: &'static str,
    /// Equality on owner and Pod UID. Inclusive milliseconds for log times
    /// and span overlap. The witness is for review, never a query parameter.
    #[serde(serialize_with = "serialize_link")]
    pub link: DataLink<'a>,
}

// Keep the typed, registered DataLink intact. Print only the selector and
// witness, scoped by the report header. No metric labels, values or VIP.
fn serialize_link<S: Serializer>(
    link: &DataLink<'_>,
    out: S,
) -> std::result::Result<S::Ok, S::Error> {
    let binding = match link.binding {
        DataLinkBinding::Logs {
            source_id,
            severity_min,
            limit,
        } => json!({
            "signal": "logs", "source_id": source_id, "severity_min": format!("{severity_min:?}"), "limit": limit
        }),
        DataLinkBinding::Traces {
            source_id,
            error_only,
            limit,
        } => json!({
            "signal": "traces", "source_id": source_id, "error_only": error_only, "limit": limit
        }),
    };
    json!({
        "pod_uid": link.pod_uid,
        "inclusive_ms": link.window,
        "binding": binding,
        "confirmed_by": {
            "series_id": link.confirmed_by.series_id,
            "timestamp_ms": link.confirmed_by.timestamp_ms
        }
    })
    .serialize(out)
}

/// Gaps use the same half-open [from_ms, until_ms) convention as the input.
/// A metric gap applies to one backend and may overlap a sibling's link.
#[derive(Debug, Eq, PartialEq, Serialize)]
pub struct Gap<'a> {
    pub from_ms: i64,
    pub until_ms: i64,
    #[serde(flatten)]
    pub reason: Reason<'a>,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum Reason<'a> {
    /// Missing inventory, unresolved endpoint or incomplete Pod coverage.
    UnknownMembership,
    EmptySet {
        service_uid: &'a str,
    },
    /// No unambiguous matching identity in the committed directory.
    UnresolvedMetric {
        service_uid: &'a str,
        pod_uid: &'a str,
    },
    /// A matching identity exists but has no non-stale committed point here.
    NoCommittedSample {
        service_uid: &'a str,
        pod_uid: &'a str,
    },
}

pub struct Capture<'a> {
    owner: EntityScope<'a>,
    services: ServiceHistory<'a>,
    pods: PodHistory,
    paths: EntityHistory,
}

impl<'a> Capture<'a> {
    /// Build both Pod indexes from one validated, bounded snapshot import.
    pub fn import(owner: EntityScope<'a>, services: &[u8], snapshots: &[u8]) -> Result<Self> {
        if owner.scope.is_reserved() {
            return Err(LinkError::Forbidden);
        }
        let services = ServiceHistory::import(owner, services)?;
        let bytes = 8 << 20;
        let (paths, pods) = pods::import_history(owner, snapshots, bytes, Some(bytes)).map_err(
            |error| match error {
                pods::Error::Entity(e) => LinkError::from(e),
                _ => LinkError::InvalidInput,
            },
        )?;
        Ok(Self {
            owner,
            services,
            pods: pods.ok_or(LinkError::InvalidInput)?,
            paths,
        })
    }

    pub fn register(&self, bindings: &[DataLinkBinding]) -> Result<ServiceLinks<'_>> {
        Ok(ServiceLinks(Some(Registration {
            capture: self,
            resolver: DataLinks::for_pods(self.owner, &self.paths, bindings)?,
            logs: bindings
                .iter()
                .any(|b| matches!(b, DataLinkBinding::Logs { .. })),
            traces: bindings
                .iter()
                .any(|b| matches!(b, DataLinkBinding::Traces { .. })),
        })))
    }
}

struct Registration<'a> {
    capture: &'a Capture<'a>,
    resolver: DataLinks<'a>,
    logs: bool,
    traces: bool,
}

#[derive(Default)]
pub struct ServiceLinks<'a>(Option<Registration<'a>>);

fn identifier(name: &str) -> bool {
    (1..=253).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn authorize(plan: &[history::Segment<'_>], grant: &Grant<'_>) -> Result<usize> {
    let mut queries = 0usize;
    for segment in plan {
        if let Membership::Known(set) = &segment.membership {
            let allowed = grant
                .generations
                .get(set.service_uid)
                .ok_or(LinkError::Forbidden)?;
            if set.service != grant.service
                || set.backends.iter().any(|p| !allowed.contains(p.pod_uid))
            {
                return Err(LinkError::Forbidden);
            }
            if !identifier(set.service_uid) || set.backends.iter().any(|p| !identifier(p.pod_uid)) {
                return Err(LinkError::InvalidInput);
            }
            queries = queries
                .checked_add(set.backends.len())
                .ok_or(LinkError::Budget)?;
        }
    }
    Ok(queries)
}

impl<'a> Registration<'a> {
    // Check every generation and member before the first storage access.
    fn prepare(
        &self,
        grant: &Grant<'_>,
        from_ms: i64,
        until_ms: i64,
        signals: Signals,
        budget: history::Budget,
    ) -> Result<(Vec<history::Segment<'a>>, usize)> {
        let owner = self.capture.owner;
        let window =
            TimeRange::half_open(from_ms, until_ms).map_err(|_| LinkError::InvalidInput)?;
        if grant.owner != owner
            || !grant.window.contains_range(window)
            || grant.generations.is_empty()
        {
            return Err(LinkError::Forbidden);
        }
        if !grant.tablet.is_valid()
            || !identifier(grant.service)
            || !(1..=255).contains(&grant.metric.len())
            || !grant.metric.bytes().enumerate().all(|(i, b)| {
                b.is_ascii_alphabetic() || matches!(b, b'_' | b':') || (i > 0 && b.is_ascii_digit())
            })
        {
            return Err(LinkError::InvalidInput);
        }
        if until_ms.saturating_sub(from_ms) > 86_400_000 {
            return Err(LinkError::Budget);
        }
        let segments = self.capture.services.query(
            owner,
            &self.capture.pods,
            grant.tcp_vip,
            from_ms,
            until_ms,
            budget,
        )?;
        let queries = authorize(&segments, grant)?;
        // Even an empty or unresolved set must not hide a missing binding.
        if (matches!(signals, Signals::Logs | Signals::Both) && !self.logs)
            || (matches!(signals, Signals::Traces | Signals::Both) && !self.traces)
        {
            return Err(LinkError::Unbound);
        }
        Ok((segments, queries))
    }
}

impl<'a> ServiceLinks<'a> {
    /// Resolve each (membership interval, Pod UID) independently on the same
    /// immutable pool. Any authorization, budget or storage failure drops the
    /// entire plan. No external connector or execution step is involved.
    pub fn resolve<F: Fs, C: Clock>(
        &self,
        grant: &Grant<'_>,
        pool: &PersistentTabletPool<F, C>,
        from_ms: i64,
        until_ms: i64,
        signals: Signals,
        budget: Budget,
    ) -> Result<Plan<'a>> {
        let reg = self.0.as_ref().ok_or(LinkError::Disabled)?;
        let capture = reg.capture;
        let owner = capture.owner;
        let start = Instant::now();
        let timeout = budget.links.timeout.min(LinkBudget::MAX.timeout);
        let remaining = || {
            timeout
                .checked_sub(start.elapsed())
                .filter(|d| !d.is_zero())
                .ok_or(LinkError::Budget)
        };
        let lookup_bytes = budget.lookup_bytes.min(Budget::MAX.lookup_bytes);
        let (segments, queries) = reg.prepare(
            grant,
            from_ms,
            until_ms,
            signals,
            history::Budget {
                max_fanout: budget.max_fanout.min(Budget::MAX.max_fanout),
                max_items: budget.max_items,
                lookup_bytes,
                timeout: remaining()?,
            },
        )?;
        if queries > budget.max_queries.min(Budget::MAX.max_queries) {
            return Err(LinkError::Budget);
        }
        // resolve() does not return a count of scanned rows. Never replenish
        // unused shares: even stale-only and empty calls consume their quota.
        let samples = budget.links.max_samples.min(LinkBudget::MAX.max_samples);
        let per_query = samples.checked_div(queries).unwrap_or_default();
        let mut links_left = budget.links.max_links.min(LinkBudget::MAX.max_links);
        if queries != 0 && (per_query == 0 || links_left == 0) {
            return Err(LinkError::Budget);
        }
        remaining()?;
        let fence = pool
            .tablet_fence_state(grant.tablet)
            .map_err(|_| LinkError::Unavailable)?;
        if !matches!(fence.role, TabletRole::Primary | TabletRole::Secondary) {
            return Err(LinkError::Unavailable);
        }
        let (directory, _) = pool
            .tablet_directory_with_gen(grant.tablet)
            .map_err(|_| LinkError::Unavailable)?;
        let mut plan = Plan {
            scope: owner.scope,
            cluster: owner.cluster.ok_or(LinkError::InvalidInput)?,
            namespace: owner.namespace,
            tablet: grant.tablet,
            watermark: ReadWatermark::new(fence.installed_epoch, fence.committed_seq),
            conditions: Vec::new(),
            gaps: Vec::new(),
        };
        for segment in segments {
            remaining()?;
            let history::Segment {
                from_ms,
                until_ms,
                membership,
            } = segment;
            let gap = |reason| Gap {
                from_ms,
                until_ms,
                reason,
            };
            let Membership::Known(set) = membership else {
                plan.gaps.push(gap(Reason::UnknownMembership));
                continue;
            };
            let service_uid = set.service_uid;
            if set.backends.is_empty() {
                plan.gaps.push(gap(Reason::EmptySet { service_uid }));
                continue;
            }
            let window =
                TimeRange::half_open(from_ms, until_ms).map_err(|_| LinkError::InvalidInput)?;
            for backend in set.backends {
                let pod_uid = backend.pod_uid;
                let request = LinkRequest {
                    tablet: grant.tablet,
                    metric: EntityQuery {
                        entity: Entity::Pod(pod_uid),
                        metric: grant.metric,
                        labels: &[],
                        max_bytes: lookup_bytes,
                    },
                    window,
                    signals,
                    budget: LinkBudget {
                        max_samples: per_query,
                        max_links: links_left,
                        timeout: remaining()?,
                    },
                };
                let result = match reg.resolver.resolve(owner, pool, request) {
                    Err(LinkError::Unknown) => {
                        plan.gaps.push(gap(Reason::UnresolvedMetric {
                            service_uid,
                            pod_uid,
                        }));
                        continue;
                    }
                    other => other?,
                };
                // ServiceHistory splits at every Pod placement boundary.
                // A partial match here would contradict that same import.
                if !result.unknown.is_empty() {
                    return Err(LinkError::Unknown);
                }
                if result.links.is_empty() {
                    plan.gaps.push(gap(Reason::NoCommittedSample {
                        service_uid,
                        pod_uid,
                    }));
                    continue;
                }
                links_left = links_left
                    .checked_sub(result.links.len())
                    .ok_or(LinkError::Budget)?;
                for link in result.links {
                    if link.owner != owner || link.pod_uid != pod_uid {
                        return Err(LinkError::Forbidden);
                    }
                    if link.window != window
                        || !(window.min_ts..=window.max_ts)
                            .contains(&link.confirmed_by.timestamp_ms)
                    {
                        return Err(LinkError::Unknown);
                    }
                    capture.check_witness(directory, service_uid, link, lookup_bytes)?;
                    plan.conditions.push(Condition {
                        service_uid,
                        inferred_via: set.inferred_via,
                        link,
                    });
                }
            }
        }
        remaining()?;
        Ok(plan)
    }
}

impl Capture<'_> {
    // EntityQuery checks scope, metric, cluster, namespace, Pod, optional
    // instance and uid/pod_uid. Reject conflicting labels on the witness.
    fn check_witness(
        &self,
        directory: &ReplicaSeriesDirectory,
        service_uid: &str,
        link: DataLink<'_>,
        max_bytes: usize,
    ) -> Result<()> {
        let path = self
            .pods
            .at(
                PodQuery {
                    owner: self.owner,
                    pod_uid: link.pod_uid,
                    max_bytes,
                },
                link.confirmed_by.timestamp_ms,
            )?
            .and_then(PodVersion::placement)
            .ok_or(LinkError::Unknown)?;
        if path.from_ms > link.window.min_ts
            || path.until_ms.is_none_or(|end| end <= link.window.max_ts)
        {
            return Err(LinkError::Unknown);
        }
        let mut consistent = true;
        let present = directory.visit_labels(link.confirmed_by.series_id, |name, value| {
            let expected = match name {
                "k8s.namespace.name" | "k8s_namespace_name" => path.owner.namespace,
                "service_uid" | "k8s_service_uid" | "k8s.service.uid" => service_uid,
                "k8s_pod_uid" | "k8s.pod.uid" => path.pod_uid,
                "deployment_uid" => path.deployment_uid,
                "replicaset_uid" | "replica_set_uid" => path.replica_set_uid,
                "node_uid" | "k8s_node_uid" | "k8s.node.uid" => path.node_uid,
                _ => return true,
            };
            consistent &= value == expected;
            consistent
        });
        if !present {
            return Err(LinkError::Unavailable);
        }
        if !consistent {
            return Err(LinkError::Forbidden);
        }
        Ok(())
    }
}

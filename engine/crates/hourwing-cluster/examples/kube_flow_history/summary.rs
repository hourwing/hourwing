// SPDX-License-Identifier: Apache-2.0
//! Explicit per-Service UID offline summary over authorized flow findings.
//!
//! Counts are deduplicated observation records in [from_ms, until_ms), never
//! distinct requests, traffic shares, or success rates. Only findings proven
//! as Path::ObservedViaService for the exact target Service UID enter
//! proven_backends. Candidate-only (VIP-only), stale/conflicting, and unknown
//! records are reported separately. Other services and non-service direct
//! records appear as counts only, without exposing foreign identities.

use super::history::services::{Backend, Membership, ServiceHistory};
use super::history::{self, Grant, Path, PodCheck};
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::EntityError;
use hourwing_tablet_contract::ScopeId;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;

type Result<T> = std::result::Result<T, EntityError>;

pub const USAGE: &str = "usage: kube_flow_history SCOPE CLUSTER NAMESPACE SOURCE FROM_MS UNTIL_MS \
    CALLER_UIDS SERVICE_UIDS SLICE_UIDS BACKEND_UIDS POD_SNAPSHOTS SERVICE_HISTORY OBSERVATIONS \
    [--summary SERVICE_UID [SUMMARY_FROM_MS SUMMARY_UNTIL_MS] | --compare SERVICE_UID SPLIT_MS]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Query<'a> {
    pub service_uid: &'a str,
    pub from_ms: i64,
    pub until_ms: i64,
}

impl<'a> Query<'a> {
    pub fn parse(
        args: &'a [String],
        default_from_ms: i64,
        default_until_ms: i64,
    ) -> std::result::Result<Option<Self>, Box<dyn Error>> {
        match args {
            [] => Ok(None),
            [flag, service_uid] if flag == "--summary" => Ok(Some(Self {
                service_uid,
                from_ms: default_from_ms,
                until_ms: default_until_ms,
            })),
            [flag, service_uid, from, until] if flag == "--summary" => Ok(Some(Self {
                service_uid,
                from_ms: from.parse()?,
                until_ms: until.parse()?,
            })),
            _ => Err(USAGE.into()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Mode<'a> {
    Lookup,
    Summary(Query<'a>),
    Compare { query: Query<'a>, split_ms: i64 },
}

impl<'a> Mode<'a> {
    pub fn parse(
        args: &'a [String],
        from_ms: i64,
        until_ms: i64,
    ) -> std::result::Result<Self, Box<dyn Error>> {
        match args {
            [flag, service_uid, split] if flag == "--compare" => Ok(Self::Compare {
                query: Query {
                    service_uid,
                    from_ms,
                    until_ms,
                },
                split_ms: split.parse()?,
            }),
            _ => Ok(Query::parse(args, from_ms, until_ms)?.map_or(Self::Lookup, Self::Summary)),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ProvenBackend<'a> {
    pub pod_uid: &'a str,
    pub pod: &'a str,
    pub observations: usize,
    pub first_ms: i64,
    pub last_ms: i64,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct CandidateOnly<'a> {
    pub observations: usize,
    pub first_ms: Option<i64>,
    pub last_ms: Option<i64>,
    pub candidate_pod_uids: BTreeSet<&'a str>,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct Bucket {
    pub observations: usize,
    pub first_ms: Option<i64>,
    pub last_ms: Option<i64>,
    pub by_path: BTreeMap<&'static str, usize>,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct Unattributed<'a> {
    pub candidate_only: CandidateOnly<'a>,
    pub stale: Bucket,
    pub unknown: Bucket,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Summary<'a> {
    pub scope: ScopeId,
    pub cluster: &'a str,
    pub namespace: &'a str,
    pub source: &'a str,
    pub service_uid: &'a str,
    pub from_ms: i64,
    pub until_ms: i64,
    pub observations_in_window: usize,
    pub proven_observations: usize,
    pub other_service_observations: usize,
    pub direct_observations: usize,
    pub proven_backends: Vec<ProvenBackend<'a>>,
    pub unattributed: Unattributed<'a>,
}

fn update_bounds(first_ms: &mut Option<i64>, last_ms: &mut Option<i64>, at_ms: i64) {
    *first_ms = Some(first_ms.map_or(at_ms, |first| first.min(at_ms)));
    *last_ms = Some(last_ms.map_or(at_ms, |last| last.max(at_ms)));
}

impl<'a> CandidateOnly<'a> {
    fn record(&mut self, at_ms: i64, backends: &[Backend<'a>]) {
        self.observations += 1;
        update_bounds(&mut self.first_ms, &mut self.last_ms, at_ms);
        self.candidate_pod_uids
            .extend(backends.iter().map(|backend| backend.pod_uid));
    }
}

impl Bucket {
    fn record(&mut self, at_ms: i64, path: &'static str) {
        self.observations += 1;
        update_bounds(&mut self.first_ms, &mut self.last_ms, at_ms);
        *self.by_path.entry(path).or_default() += 1;
    }
}

/// Resolve the full authorized batch with history::resolve, then aggregate
/// observations in [query.from_ms, query.until_ms) for one exact Service UID.
pub fn summarize<'a>(
    grant: Grant<'a>,
    query: Query<'a>,
    services: &'a ServiceHistory<'_>,
    pods: &'a PodHistory,
    input: &[u8],
) -> Result<Summary<'a>> {
    let (cluster, findings) = resolve_batch(grant, query, services, pods, input)?;
    summarize_window(grant, query, cluster, &findings)
}

/// Validate and resolve once so replays, conflicting IDs and membership
/// budgets are handled across the split, even for out-of-window rows.
pub(super) fn summarize_pair<'a>(
    grant: Grant<'a>,
    query: Query<'a>,
    split_ms: i64,
    services: &'a ServiceHistory<'_>,
    pods: &'a PodHistory,
    input: &[u8],
) -> Result<(Summary<'a>, Summary<'a>)> {
    if query.from_ms >= split_ms || split_ms >= query.until_ms {
        return Err(EntityError::InvalidInput);
    }
    let (cluster, findings) = resolve_batch(grant, query, services, pods, input)?;
    let window = |from_ms, until_ms| {
        let query = Query {
            from_ms,
            until_ms,
            ..query
        };
        summarize_window(grant, query, cluster, &findings)
    };
    Ok((
        window(query.from_ms, split_ms)?,
        window(split_ms, query.until_ms)?,
    ))
}

fn resolve_batch<'a>(
    grant: Grant<'a>,
    query: Query<'a>,
    services: &'a ServiceHistory<'_>,
    pods: &'a PodHistory,
    input: &[u8],
) -> Result<(&'a str, Vec<history::Finding<'a>>)> {
    grant.validate()?;
    if !history::identifier(query.service_uid) || query.from_ms >= query.until_ms {
        return Err(EntityError::InvalidInput);
    }
    if query.from_ms < grant.from_ms || query.until_ms > grant.until_ms {
        return Err(EntityError::ScopeMismatch);
    }
    history::permit(grant.services, query.service_uid)?;
    let cluster = grant.owner.cluster.ok_or(EntityError::InvalidInput)?;

    let findings = history::resolve(grant, services, pods, input)?;
    Ok((cluster, findings))
}

fn summarize_window<'a>(
    grant: Grant<'a>,
    query: Query<'a>,
    cluster: &'a str,
    findings: &[history::Finding<'a>],
) -> Result<Summary<'a>> {
    let mut observations_in_window = 0usize;
    let mut proven_observations = 0usize;
    let mut other_service_observations = 0usize;
    let mut direct_observations = 0usize;
    let mut proven_backends: BTreeMap<&'a str, ProvenBackend<'a>> = BTreeMap::new();
    let mut unattributed = Unattributed::default();

    for finding in findings {
        let at_ms = finding.at_ms();
        if !(query.from_ms..query.until_ms).contains(&at_ms) {
            continue;
        }
        observations_in_window += 1;
        let claimed_service_uid = finding
            .observation
            .service
            .as_ref()
            .and_then(|service| service.service_uid.as_deref());
        match &finding.api_membership {
            None => {
                direct_observations += 1;
            }
            Some(Membership::Unknown) => {
                unattributed.unknown.record(at_ms, "unknown_service");
            }
            Some(Membership::Known(set)) if set.service_uid != query.service_uid => {
                if finding.path == Path::ServiceUidConflict
                    && claimed_service_uid == Some(query.service_uid)
                {
                    unattributed.stale.record(at_ms, "service_uid_conflict");
                } else {
                    other_service_observations += 1;
                }
            }
            Some(Membership::Known(set)) => match (&finding.path, &finding.observed_backend) {
                (Path::ObservedViaService, PodCheck::Verified(backend)) => {
                    proven_observations += 1;
                    let group = proven_backends
                        .entry(backend.pod_uid)
                        .or_insert(ProvenBackend {
                            pod_uid: backend.pod_uid,
                            pod: backend.pod,
                            observations: 0,
                            first_ms: at_ms,
                            last_ms: at_ms,
                        });
                    group.observations += 1;
                    group.first_ms = group.first_ms.min(at_ms);
                    group.last_ms = group.last_ms.max(at_ms);
                }
                (Path::VipOnly, _) => {
                    unattributed.candidate_only.record(at_ms, &set.backends);
                }
                (Path::ServiceUidConflict, _) => {
                    unattributed.stale.record(at_ms, "service_uid_conflict");
                }
                (Path::BackendUidConflict, _) => {
                    unattributed.stale.record(at_ms, "backend_uid_conflict");
                }
                (Path::BackendOutsideMembership, _) => {
                    unattributed
                        .stale
                        .record(at_ms, "backend_outside_membership");
                }
                (Path::MissingServiceUid, _) => {
                    unattributed.unknown.record(at_ms, "missing_service_uid");
                }
                (Path::UnverifiedBackend, _) => {
                    unattributed.unknown.record(at_ms, "unverified_backend");
                }
                (Path::UnverifiedCaller, _) => {
                    unattributed.unknown.record(at_ms, "unverified_caller");
                }
                (Path::UnknownService | Path::ObservedDirect, _)
                | (Path::ObservedViaService, _) => {
                    return Err(EntityError::AmbiguousHistory);
                }
            },
        }
    }

    Ok(Summary {
        scope: grant.owner.scope,
        cluster,
        namespace: grant.owner.namespace,
        source: grant.source,
        service_uid: query.service_uid,
        from_ms: query.from_ms,
        until_ms: query.until_ms,
        observations_in_window,
        proven_observations,
        other_service_observations,
        direct_observations,
        proven_backends: proven_backends.into_values().collect(),
        unattributed,
    })
}

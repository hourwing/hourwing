// SPDX-License-Identifier: Apache-2.0
//! Compare deduplicated observations for one Service UID. A zero means
//! no proven observation in that window. Counts cannot establish request
//! share, a traffic interruption or removal of a backend.

use super::history::{services::ServiceHistory, Grant};
use super::summary::{summarize_pair, Query, Summary};
use hourwing_tablet_contract::entity_events::PodHistory;
use hourwing_tablet_contract::series::entity::EntityError;
use hourwing_tablet_contract::ScopeId;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Serialize)]
struct Window {
    from_ms: i64,
    until_ms: i64,
    observations_in_window: usize,
    proven_observations: usize,
    candidate_only_observations: usize,
    stale_observations: usize,
    unknown_observations: usize,
    other_service_observations: usize,
    direct_observations: usize,
}

impl From<&Summary<'_>> for Window {
    fn from(summary: &Summary<'_>) -> Self {
        Self {
            from_ms: summary.from_ms,
            until_ms: summary.until_ms,
            observations_in_window: summary.observations_in_window,
            proven_observations: summary.proven_observations,
            candidate_only_observations: summary.unattributed.candidate_only.observations,
            stale_observations: summary.unattributed.stale.observations,
            unknown_observations: summary.unattributed.unknown.observations,
            other_service_observations: summary.other_service_observations,
            direct_observations: summary.direct_observations,
        }
    }
}

#[derive(Debug, Serialize)]
struct BackendDelta<'a> {
    pod_uid: &'a str,
    before_observations: usize,
    after_observations: usize,
    delta_observations: i64,
}

#[derive(Debug, Serialize)]
pub struct Comparison<'a> {
    scope: ScopeId,
    cluster: &'a str,
    namespace: &'a str,
    source: &'a str,
    service_uid: &'a str,
    split_ms: i64,
    before: Window,
    after: Window,
    proven_backends: Vec<BackendDelta<'a>>,
}

pub fn compare<'a>(
    grant: Grant<'a>,
    query: Query<'a>,
    split_ms: i64,
    services: &'a ServiceHistory<'_>,
    pods: &'a PodHistory,
    input: &[u8],
) -> Result<Comparison<'a>, EntityError> {
    let (before, after) = summarize_pair(grant, query, split_ms, services, pods, input)?;
    // Only proven UIDs participate in the union. Missing counts stay zero,
    // including when the same UID was merely a candidate in the other window.
    let mut counts: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    for backend in &before.proven_backends {
        counts.entry(backend.pod_uid).or_default().0 = backend.observations;
    }
    for backend in &after.proven_backends {
        counts.entry(backend.pod_uid).or_default().1 = backend.observations;
    }
    let proven_backends = counts
        .into_iter()
        .map(|(pod_uid, (before, after))| BackendDelta {
            pod_uid,
            before_observations: before,
            after_observations: after,
            // Both counts are bounded by history::MAX_EVENTS per input batch.
            delta_observations: after as i64 - before as i64,
        })
        .collect();
    Ok(Comparison {
        scope: before.scope,
        cluster: before.cluster,
        namespace: before.namespace,
        source: before.source,
        service_uid: before.service_uid,
        split_ms,
        before: Window::from(&before),
        after: Window::from(&after),
        proven_backends,
    })
}

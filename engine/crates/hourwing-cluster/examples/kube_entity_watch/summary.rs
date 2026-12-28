// SPDX-License-Identifier: Apache-2.0
//! A distribution of exported samples, with no inference about replica counts.

use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::series::prom_entity::PointResolution;
use hourwing_tablet_contract::{ReadWatermark, ScopeId};
use serde::{Serialize, Serializer};
use std::collections::BTreeMap;

pub(super) fn validate_deployment_uid(deployment_uid: &str) -> Result<&str, &'static str> {
    if deployment_uid.is_empty() || deployment_uid.chars().any(char::is_whitespace) {
        return Err("expected an explicit Deployment UID");
    }
    Ok(deployment_uid)
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Window<'a> {
    deployment_uid: &'a str,
    from_ms: i64,
    until_ms: i64,
}

impl<'a> Window<'a> {
    pub(super) fn new(
        deployment_uid: &'a str,
        from_ms: i64,
        until_ms: i64,
    ) -> Result<Self, &'static str> {
        let deployment_uid = validate_deployment_uid(deployment_uid)?;
        if from_ms >= until_ms {
            return Err("expected from_ms < until_ms");
        }
        Ok(Self {
            deployment_uid,
            from_ms,
            until_ms,
        })
    }

    pub(super) fn deployment_uid(&self) -> &'a str {
        self.deployment_uid
    }

    pub(super) fn start_ms(&self) -> i64 {
        self.from_ms
    }

    pub(super) fn until_ms(&self) -> i64 {
        self.until_ms
    }

    pub(super) fn contains(&self, ts: i64) -> bool {
        (self.from_ms..self.until_ms).contains(&ts)
    }
}

#[derive(Serialize)]
pub(super) struct Contributor<'a> {
    pub(super) pod_uid: &'a str,
    pub(super) node_uid: &'a str,
    pub(super) pod: &'a str,
    pub(super) points: usize,
    pub(super) first_ms: i64,
    pub(super) last_ms: i64,
}

// Borrow the pinned history strings. Group only proven hits and emit them
// in UID order, independently of the order of series in the export.
pub(super) type Groups<'a> = BTreeMap<(&'a str, &'a str), Contributor<'a>>;

fn contributors<S: Serializer>(groups: &Groups<'_>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(groups.values())
}

#[derive(Default, Serialize)]
pub(super) struct Distribution<'a> {
    pub(super) points_in_window: usize,
    pub(super) matched_points: usize,
    pub(super) other_deployment_points: usize,
    pub(super) unresolved_by_reason: BTreeMap<String, usize>,
    #[serde(serialize_with = "contributors")]
    pub(super) contributors: Groups<'a>,
}

impl<'a> Distribution<'a> {
    // None denotes an exported null. Neither null nor a failed lookup is
    // evidence for ANY deployment, even when a neighbouring point resolved.
    pub(super) fn observe(
        &mut self,
        deployment_uid: &str,
        ts: i64,
        point: Option<PointResolution<'a>>,
    ) {
        self.points_in_window += 1;
        let reason = match point.map(|p| p.placement) {
            Some(Ok((_, p))) => {
                if p.deployment_uid != deployment_uid {
                    self.other_deployment_points += 1;
                    return;
                }
                self.matched_points += 1;
                let group =
                    self.contributors
                        .entry((p.pod_uid, p.node_uid))
                        .or_insert(Contributor {
                            pod_uid: p.pod_uid,
                            node_uid: p.node_uid,
                            pod: p.pod,
                            points: 0,
                            first_ms: ts,
                            last_ms: ts,
                        });
                group.points += 1;
                group.first_ms = group.first_ms.min(ts);
                group.last_ms = group.last_ms.max(ts);
                return;
            }
            Some(Err(reason)) => format!("{reason:?}"),
            None => "NaNOrStale".to_owned(),
        };
        *self.unresolved_by_reason.entry(reason).or_default() += 1;
    }

    pub(super) fn unresolved_points(&self) -> usize {
        self.unresolved_by_reason.values().sum()
    }
}

#[derive(Serialize)]
pub(super) struct Summary<'a> {
    scope: ScopeId,
    cluster: Option<&'a str>,
    namespace: &'a str,
    metric: &'a str,
    binding: &'a str,
    watermark: ReadWatermark,
    #[serde(flatten)]
    window: Window<'a>,
    #[serde(flatten)]
    distribution: Distribution<'a>,
}

impl<'a> Summary<'a> {
    pub(super) fn new(
        window: Window<'a>,
        owner: EntityScope<'a>,
        metric: &'a str,
        binding: &'a str,
        watermark: ReadWatermark,
    ) -> Self {
        Self {
            scope: owner.scope,
            cluster: owner.cluster,
            namespace: owner.namespace,
            metric,
            binding,
            watermark,
            window,
            distribution: Distribution::default(),
        }
    }

    pub(super) fn observe(&mut self, ts: i64, point: Option<PointResolution<'a>>) {
        if !self.window.contains(ts) {
            return;
        }
        self.distribution
            .observe(self.window.deployment_uid(), ts, point);
    }
}

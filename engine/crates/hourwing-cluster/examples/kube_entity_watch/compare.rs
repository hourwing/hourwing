// SPDX-License-Identifier: Apache-2.0
//! Compare exported sample distributions across two adjacent half-open
//! windows for one exact Deployment UID. Sample counts, deltas and
//! single-window UIDs reflect observed samples only and cannot infer
//! scaling, migration, replica counts or runtime duration.

use super::summary::{validate_deployment_uid, Contributor, Distribution, Groups, Window};
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::series::prom_entity::PointResolution;
use hourwing_tablet_contract::{ReadWatermark, ScopeId};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
pub(super) struct Windows<'a> {
    before: Window<'a>,
    after: Window<'a>,
}

impl<'a> Windows<'a> {
    pub(super) fn new(
        deployment_uid: &'a str,
        from_ms: i64,
        split_ms: i64,
        until_ms: i64,
    ) -> Result<Self, &'static str> {
        let deployment_uid = validate_deployment_uid(deployment_uid)?;
        if from_ms >= split_ms || split_ms >= until_ms {
            return Err("expected from_ms < split_ms < until_ms");
        }
        let before = Window::new(deployment_uid, from_ms, split_ms)?;
        let after = Window::new(deployment_uid, split_ms, until_ms)?;
        Ok(Self { before, after })
    }
}

fn delta(before: usize, after: usize) -> i64 {
    i64::try_from(after)
        .unwrap_or(i64::MAX)
        .saturating_sub(i64::try_from(before).unwrap_or(i64::MAX))
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ObservedWindow {
    BeforeOnly,
    AfterOnly,
    Both,
}

impl ObservedWindow {
    fn from_counts(before: usize, after: usize) -> Self {
        match (before > 0, after > 0) {
            (true, false) => Self::BeforeOnly,
            (false, true) => Self::AfterOnly,
            _ => Self::Both,
        }
    }
}

#[derive(Serialize)]
struct WindowSummary {
    from_ms: i64,
    until_ms: i64,
    points_in_window: usize,
    matched_points: usize,
    other_deployment_points: usize,
    unresolved_points: usize,
    unresolved_by_reason: BTreeMap<String, usize>,
}

fn split_distribution<'a>(
    window: Window<'_>,
    distribution: Distribution<'a>,
) -> (WindowSummary, Groups<'a>) {
    let unresolved_points = distribution.unresolved_points();
    let summary = WindowSummary {
        from_ms: window.start_ms(),
        until_ms: window.until_ms(),
        points_in_window: distribution.points_in_window,
        matched_points: distribution.matched_points,
        other_deployment_points: distribution.other_deployment_points,
        unresolved_points,
        unresolved_by_reason: distribution.unresolved_by_reason,
    };
    (summary, distribution.contributors)
}

#[derive(Default)]
struct NodeCounts {
    before: usize,
    after: usize,
}

#[derive(Default)]
struct PodPair<'a> {
    before: Option<Contributor<'a>>,
    after: Option<Contributor<'a>>,
}

#[derive(Serialize)]
struct NodeDelta<'a> {
    node_uid: &'a str,
    before_points: usize,
    after_points: usize,
    delta_points: i64,
    observed_in: ObservedWindow,
}

#[derive(Serialize)]
struct PodDelta<'a> {
    pod_uid: &'a str,
    node_uid: &'a str,
    pod: &'a str,
    before_points: usize,
    after_points: usize,
    delta_points: i64,
    observed_in: ObservedWindow,
    #[serde(skip_serializing_if = "Option::is_none")]
    before_first_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    before_last_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after_first_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after_last_ms: Option<i64>,
}

#[derive(Serialize)]
pub(super) struct Report<'a> {
    scope: ScopeId,
    cluster: Option<&'a str>,
    namespace: &'a str,
    metric: &'a str,
    binding: &'a str,
    watermark: ReadWatermark,
    deployment_uid: &'a str,
    from_ms: i64,
    split_ms: i64,
    until_ms: i64,
    before: WindowSummary,
    after: WindowSummary,
    delta_matched_points: i64,
    nodes: Vec<NodeDelta<'a>>,
    pods: Vec<PodDelta<'a>>,
    before_only_node_uids: Vec<&'a str>,
    after_only_node_uids: Vec<&'a str>,
    before_only_pod_uids: Vec<&'a str>,
    after_only_pod_uids: Vec<&'a str>,
}

pub(super) struct Compare<'a> {
    scope: ScopeId,
    cluster: Option<&'a str>,
    namespace: &'a str,
    metric: &'a str,
    binding: &'a str,
    watermark: ReadWatermark,
    windows: Windows<'a>,
    before: Distribution<'a>,
    after: Distribution<'a>,
}

impl<'a> Compare<'a> {
    pub(super) fn new(
        windows: Windows<'a>,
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
            windows,
            before: Distribution::default(),
            after: Distribution::default(),
        }
    }

    pub(super) fn observe(&mut self, ts: i64, point: Option<PointResolution<'a>>) {
        let uid = self.windows.before.deployment_uid();
        if self.windows.before.contains(ts) {
            self.before.observe(uid, ts, point);
        } else if self.windows.after.contains(ts) {
            self.after.observe(uid, ts, point);
        }
    }

    pub(super) fn finish(self) -> Report<'a> {
        let (before, before_groups) = split_distribution(self.windows.before, self.before);
        let (after, after_groups) = split_distribution(self.windows.after, self.after);
        let delta_matched_points = delta(before.matched_points, after.matched_points);

        let mut node_counts: BTreeMap<&'a str, NodeCounts> = BTreeMap::new();
        let mut pod_pairs: BTreeMap<(&'a str, &'a str), PodPair<'a>> = BTreeMap::new();
        let mut before_pod_uids = BTreeSet::new();
        let mut after_pod_uids = BTreeSet::new();
        for (key, contributor) in before_groups {
            node_counts.entry(contributor.node_uid).or_default().before += contributor.points;
            before_pod_uids.insert(key.0);
            pod_pairs.entry(key).or_default().before = Some(contributor);
        }
        for (key, contributor) in after_groups {
            node_counts.entry(contributor.node_uid).or_default().after += contributor.points;
            after_pod_uids.insert(key.0);
            pod_pairs.entry(key).or_default().after = Some(contributor);
        }

        let mut nodes = Vec::with_capacity(node_counts.len());
        let mut before_only_node_uids = Vec::new();
        let mut after_only_node_uids = Vec::new();
        for (node_uid, counts) in node_counts {
            let observed_in = ObservedWindow::from_counts(counts.before, counts.after);
            match observed_in {
                ObservedWindow::BeforeOnly => before_only_node_uids.push(node_uid),
                ObservedWindow::AfterOnly => after_only_node_uids.push(node_uid),
                ObservedWindow::Both => {}
            }
            nodes.push(NodeDelta {
                node_uid,
                before_points: counts.before,
                after_points: counts.after,
                delta_points: delta(counts.before, counts.after),
                observed_in,
            });
        }

        let before_only_pod_uids: Vec<&'a str> = before_pod_uids
            .difference(&after_pod_uids)
            .copied()
            .collect();
        let after_only_pod_uids: Vec<&'a str> = after_pod_uids
            .difference(&before_pod_uids)
            .copied()
            .collect();
        let mut pods = Vec::with_capacity(pod_pairs.len());
        for ((pod_uid, node_uid), pair) in pod_pairs {
            let pod = match (&pair.before, &pair.after) {
                (Some(c), _) | (_, Some(c)) => c.pod,
                (None, None) => continue,
            };
            let before_points = pair.before.as_ref().map_or(0, |c| c.points);
            let after_points = pair.after.as_ref().map_or(0, |c| c.points);
            pods.push(PodDelta {
                pod_uid,
                node_uid,
                pod,
                before_points,
                after_points,
                delta_points: delta(before_points, after_points),
                observed_in: ObservedWindow::from_counts(before_points, after_points),
                before_first_ms: pair.before.as_ref().map(|c| c.first_ms),
                before_last_ms: pair.before.as_ref().map(|c| c.last_ms),
                after_first_ms: pair.after.as_ref().map(|c| c.first_ms),
                after_last_ms: pair.after.as_ref().map(|c| c.last_ms),
            });
        }

        Report {
            scope: self.scope,
            cluster: self.cluster,
            namespace: self.namespace,
            metric: self.metric,
            binding: self.binding,
            watermark: self.watermark,
            deployment_uid: self.windows.before.deployment_uid(),
            from_ms: self.windows.before.start_ms(),
            split_ms: self.windows.after.start_ms(),
            until_ms: self.windows.after.until_ms(),
            before,
            after,
            delta_matched_points,
            nodes,
            pods,
            before_only_node_uids,
            after_only_node_uids,
            before_only_pod_uids,
            after_only_pod_uids,
        }
    }
}

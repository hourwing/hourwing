// SPDX-License-Identifier: Apache-2.0
//! Positive evidence from one local, committed entity read.

use super::SelectedReadView;
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::{
    Entity, EntityError, EntityHistory, EntityQuery, EntityScope, PodPlacement,
};
use hourwing_tablet_contract::{ReadWatermark, SampleValue, SeriesDef, TimeRange};
use std::collections::BTreeSet;
use std::mem::size_of;

mod across;

/// Contributions from this tablet only. The window describes the request.
/// History coverage is unknown even when some samples have a confirmed path.
#[derive(Debug, PartialEq)]
pub struct ConfirmedNodeGroups<'a> {
    pub owner: EntityScope<'a>,
    pub deployment_uid: &'a str,
    pub metric: &'a str,
    pub requested_window: TimeRange,
    pub watermark: ReadWatermark,
    pub groups: Vec<NodeGroup<'a>>,
}

/// One nonempty group at an exact sample timestamp.
#[derive(Debug, PartialEq)]
pub struct NodeGroup<'a> {
    pub timestamp_ms: i64,
    pub node_uid: &'a str,
    pub sample_count: usize,
    pub sum: f64,
}

impl<F: Fs> SelectedReadView<F> {
    /// Group confirmed Deployment -> ReplicaSet -> Pod -> Node contributions
    /// in the view's single inclusive window. The caller supplies the authorized
    /// owner and Node UIDs. A path outside that grant fails the whole request.
    ///
    /// Each LWW winner contributes once at its original millisecond. Sum finite
    /// floats in ascending SeriesId order. Histograms, stale markers, other
    /// nonfinite values and overflow fail the read. No rates or interpolation.
    /// Results are ordered by (timestamp_ms, node_uid). None means no confirmed
    /// samples. Even a nonempty result cannot certify complete history or
    /// coverage across tablets. Never infer a zero from an absent group.
    ///
    /// Charge the group buffer against `query.max_bytes` before entity selection.
    /// `max_samples` bounds accepted contributions and `max_groups` bounds
    /// output. Both limits must be positive.
    /// As in [`Self::visit_entity_series`], the pinned reader, its per-series
    /// buffers, the caller's authorization set and history are separate.
    pub fn confirmed_deployment_node_groups<'a>(
        self,
        history: &'a EntityHistory,
        mut query: EntityQuery<'a>,
        owner: EntityScope<'a>,
        authorized_nodes: &BTreeSet<&str>,
        mut max_samples: usize,
        max_groups: usize,
    ) -> Result<Option<ConfirmedNodeGroups<'a>>, EntityError> {
        let [window] = self.windows.as_slice() else {
            return Err(EntityError::InvalidInput);
        };
        let Entity::Deployment(deployment_uid) = query.entity else {
            return Err(EntityError::InvalidInput);
        };
        if deployment_uid.is_empty() {
            return Err(EntityError::InvalidInput);
        }
        if owner.scope != self.scope || authorized_nodes.is_empty() {
            return Err(EntityError::ScopeMismatch);
        }
        let limit = max_groups.min(max_samples);
        if limit == 0 {
            return Err(EntityError::Budget);
        }
        let bytes = limit
            .checked_mul(size_of::<NodeGroup<'_>>())
            .ok_or(EntityError::Budget)?;
        query.max_bytes = query
            .max_bytes
            .checked_sub(bytes)
            .ok_or(EntityError::Budget)?;
        let mut result = ConfirmedNodeGroups {
            owner,
            deployment_uid,
            metric: query.metric,
            requested_window: *window,
            watermark: self.watermark,
            groups: Vec::new(),
        };
        self.visit_entity_series(history, query, |path, def, row| {
            max_samples = max_samples.checked_sub(1).ok_or(EntityError::Budget)?;
            if path.owner != owner || !authorized_nodes.contains(path.node_uid) {
                return Err(EntityError::ScopeMismatch);
            }
            verify_uids(path, def)?;
            let SampleValue::Float(value) = row.value else {
                return Err(EntityError::InvalidInput);
            };
            result.add(row.timestamp_ms, path.node_uid, value, limit)
        })?;
        Ok((!result.groups.is_empty()).then_some(result))
    }
}

// The visitor checks the Pod UID and aliases. Other explicit UIDs may
// corroborate the placement but must never redirect a contribution.
fn verify_uids(path: PodPlacement<'_>, def: &SeriesDef) -> Result<(), EntityError> {
    for label in &def.canonical_labels {
        let expected = match label.name.as_str() {
            "deployment_uid" => path.deployment_uid,
            "replicaset_uid" | "replica_set_uid" => path.replica_set_uid,
            "node_uid" => path.node_uid,
            _ => continue,
        };
        if label.value != expected {
            return Err(EntityError::AmbiguousHistory);
        }
    }
    Ok(())
}

impl<'a> ConfirmedNodeGroups<'a> {
    fn add(
        &mut self,
        timestamp_ms: i64,
        node_uid: &'a str,
        value: f64,
        limit: usize,
    ) -> Result<(), EntityError> {
        if !value.is_finite() {
            return Err(EntityError::InvalidInput);
        }
        let groups = &mut self.groups;
        match groups
            .binary_search_by_key(&(timestamp_ms, node_uid), |g| (g.timestamp_ms, g.node_uid))
        {
            Ok(index) => {
                let group = &mut groups[index];
                group.sum += value;
                if !group.sum.is_finite() {
                    return Err(EntityError::InvalidInput);
                }
                // Bounded by the number of contributions already charged.
                group.sample_count += 1;
            }
            Err(index) => {
                if groups.len() == limit {
                    return Err(EntityError::Budget);
                }
                if groups.is_empty() {
                    groups
                        .try_reserve_exact(limit)
                        .map_err(|_| EntityError::Budget)?;
                    if groups.capacity() > limit {
                        return Err(EntityError::Budget);
                    }
                }
                groups.insert(
                    index,
                    NodeGroup {
                        timestamp_ms,
                        node_uid,
                        sample_count: 1,
                        sum: value,
                    },
                );
            }
        }
        Ok(())
    }
}

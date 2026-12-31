// SPDX-License-Identifier: Apache-2.0
//! One durable placement intent at a time. An ordinary replica repair installs each
//! copy, verifies it and retires the donor. Only the old lease holder can initiate
//! a planned promotion. Losing the leader does not lose the chosen tablets.
use super::*;
use crate::peer_addr::PeerAddr;
use crate::peer_rpc::PeerRpc;
use crate::product::{MAX_STORAGE_NODES, VOTERS};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageExpansion {
    pub node: u64,
    pub primaries: BTreeSet<u64>,
    pub secondaries: BTreeSet<u64>,
}

/// Bounded number of recently finished placement plans retained in the replicated catalog.
pub const MAX_PLAN_HISTORY: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementPlanKind {
    Expansion,
    Rebalance,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementPlanReason {
    Expansion,
    Drain,
    Rebalance,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementPlanOutcome {
    Completed,
    Cancelled,
}

/// Authoritative metadata for the active [`StorageExpansion`] assigned deterministically
/// by the replicated catalog state machine on admission.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivePlacementPlan {
    pub plan_id: u64,
    pub kind: PlacementPlanKind,
    pub reason: PlacementPlanReason,
    pub admitted_catalog_version: u64,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub source_nodes: BTreeSet<u64>,
}

/// Authoritative record of a completed or cancelled placement plan stored in the replicated
/// catalog so status endpoints can report plan outcomes without inferring from version deltas.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletedPlacementPlan {
    pub plan_id: u64,
    pub kind: PlacementPlanKind,
    pub reason: PlacementPlanReason,
    pub outcome: PlacementPlanOutcome,
    pub node: u64,
    pub primaries: BTreeSet<u64>,
    pub secondaries: BTreeSet<u64>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub source_nodes: BTreeSet<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admitted_catalog_version: Option<u64>,
    pub completed_catalog_version: u64,
}

impl CompletedPlacementPlan {
    pub(super) fn status(&self) -> serde_json::Value {
        serde_json::json!({
            "plan_id": self.plan_id,
            "kind": self.kind,
            "reason": self.reason,
            "outcome": self.outcome,
            "node": self.node,
            "primaries": self.primaries,
            "secondaries": self.secondaries,
            "source_nodes": self.source_nodes,
            "admitted_catalog_version": self.admitted_catalog_version,
            "completed_catalog_version": self.completed_catalog_version,
        })
    }
}

impl StorageExpansion {
    /// Version 1 joins require a positive share of *both* roles. Rebalances
    /// require exactly one nonempty role.
    pub(super) fn is_rebalance(&self) -> bool {
        self.primaries.is_empty() != self.secondaries.is_empty()
    }

    /// Keep the display label out of Raft entries, snapshots and routing replies.
    pub(super) fn status(&self) -> serde_json::Value {
        let mut status = serde_json::json!(self);
        let kind = if self.is_rebalance() {
            "rebalance"
        } else {
            "expansion"
        };
        status["kind"] = kind.into();
        status
    }

    pub(super) fn includes(&self, tablet: u64) -> bool {
        self.primaries.contains(&tablet) || self.secondaries.contains(&tablet)
    }

    pub(super) fn needs_copy(&self, tablet: &CpTabletRecord) -> bool {
        self.includes(tablet.tablet_id)
            && tablet.secondary != Some(self.node)
            && tablet.primary != self.node
    }

    pub(super) fn needs_handoff(&self, tablet: &CpTabletRecord) -> bool {
        self.primaries.contains(&tablet.tablet_id) && tablet.secondary == Some(self.node)
    }

    pub(super) fn placement(
        catalog: &CpReplicatedCatalog,
        node: u64,
        loads: &BTreeMap<u64, u64>,
    ) -> Self {
        let mut plan = Self {
            node,
            primaries: BTreeSet::new(),
            secondaries: BTreeSet::new(),
        };
        let count = catalog.storage_nodes.len() + 1;
        let share = catalog.tablets.len() / count;
        let weight = |id: u64| loads.get(&id).copied().unwrap_or(0);
        let mut owned = BTreeMap::<u64, Vec<&CpTabletRecord>>::new();
        let mut backups = BTreeMap::<u64, usize>::new();
        let mut active = BTreeMap::<u64, u64>::new();
        for tablet in catalog.tablets.values() {
            owned.entry(tablet.primary).or_default().push(tablet);
            *active.entry(tablet.primary).or_default() += weight(tablet.tablet_id);
            if let Some(secondary) = tablet.secondary {
                *backups.entry(secondary).or_default() += 1;
            }
        }
        let mean = active.values().sum::<u64>() / count as u64;
        let mut donations = BTreeMap::<u64, usize>::new();
        for _ in 0..share {
            let Some((&source, _)) = owned.iter().max_by_key(|(id, tablets)| {
                (
                    tablets.len() - donations.get(id).copied().unwrap_or(0),
                    active[id],
                )
            }) else {
                break;
            };
            *donations.entry(source).or_default() += 1;
        }
        for (source, count) in donations {
            let mut surplus = active[&source].saturating_sub(mean);
            let candidates = owned.get_mut(&source).expect("source owns tablets");
            for remaining in (1..=count).rev() {
                let ideal = surplus / remaining as u64;
                let (index, _) = candidates
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, tablet)| {
                        (weight(tablet.tablet_id).abs_diff(ideal), tablet.tablet_id)
                    })
                    .expect("donation bounded by primary count");
                let tablet = candidates.swap_remove(index);
                plan.primaries.insert(tablet.tablet_id);
                surplus = surplus.saturating_sub(weight(tablet.tablet_id));
                // The old primary becomes the backup after handoff.
                *backups.entry(source).or_default() += 1;
                if let Some(secondary) = tablet.secondary {
                    *backups.entry(secondary).or_default() -= 1;
                }
            }
        }
        for _ in 0..share {
            let Some((tablet, source)) = catalog
                .tablets
                .values()
                .filter(|tablet| !plan.includes(tablet.tablet_id))
                .filter_map(|tablet| Some((tablet.tablet_id, tablet.secondary?)))
                .max_by_key(|(_, source)| backups[source])
            else {
                break;
            };
            plan.secondaries.insert(tablet);
            *backups.get_mut(&source).expect("counted backup") -= 1;
        }
        plan
    }
}

impl CpReplicatedCatalog {
    pub(super) fn settled_pairs(&self) -> bool {
        self.tablets.values().all(|tablet| {
            tablet.is_dual_covered()
                && tablet.retained_donors.is_empty()
                && tablet.active_migration.is_none()
                && tablet.allocated_epoch == tablet.epoch
        })
    }

    pub(super) fn stable_pairs(&self) -> bool {
        self.storage_nodes.values().all(|healthy| *healthy) && self.settled_pairs()
    }

    pub(super) fn plan_source_nodes(&self, plan: &StorageExpansion) -> BTreeSet<u64> {
        let mut sources = BTreeSet::new();
        for tablet in self.tablets.values() {
            if plan.primaries.contains(&tablet.tablet_id) {
                sources.insert(tablet.primary);
            } else if plan.secondaries.contains(&tablet.tablet_id) {
                if let Some(secondary) = tablet.secondary {
                    sources.insert(secondary);
                }
            }
        }
        sources
    }

    pub(super) fn admit_plan(
        &mut self,
        plan: StorageExpansion,
        kind: PlacementPlanKind,
        reason: PlacementPlanReason,
        source_nodes: BTreeSet<u64>,
    ) {
        self.catalog_version += 1;
        self.last_plan_id = self.last_plan_id.saturating_add(1);
        self.active_plan = Some(ActivePlacementPlan {
            plan_id: self.last_plan_id,
            kind,
            reason,
            admitted_catalog_version: self.catalog_version,
            source_nodes,
        });
        self.expansion = Some(plan);
    }

    pub(super) fn settle_active_plan(
        &mut self,
        plan: StorageExpansion,
        outcome: PlacementPlanOutcome,
    ) {
        let meta = self.active_plan.take();
        self.catalog_version += 1;
        let default_kind = if plan.is_rebalance() {
            PlacementPlanKind::Rebalance
        } else {
            PlacementPlanKind::Expansion
        };
        let default_reason = if plan.is_rebalance() {
            PlacementPlanReason::Rebalance
        } else {
            PlacementPlanReason::Expansion
        };
        let (plan_id, kind, reason, admitted_catalog_version, source_nodes) = match meta {
            Some(m) => (
                m.plan_id,
                m.kind,
                m.reason,
                Some(m.admitted_catalog_version),
                m.source_nodes,
            ),
            None => {
                self.last_plan_id = self.last_plan_id.saturating_add(1);
                (
                    self.last_plan_id,
                    default_kind,
                    default_reason,
                    None,
                    BTreeSet::new(),
                )
            }
        };
        let completed = CompletedPlacementPlan {
            plan_id,
            kind,
            reason,
            outcome,
            node: plan.node,
            primaries: plan.primaries,
            secondaries: plan.secondaries,
            source_nodes,
            admitted_catalog_version,
            completed_catalog_version: self.catalog_version,
        };
        self.last_completed_plan = Some(completed.clone());
        self.plan_history.push(completed);
        if self.plan_history.len() > MAX_PLAN_HISTORY {
            let excess = self.plan_history.len() - MAX_PLAN_HISTORY;
            self.plan_history.drain(0..excess);
        }
    }

    pub(super) fn expansion_status(&self) -> Option<serde_json::Value> {
        let plan = self.expansion.as_ref()?;
        let mut status = plan.status();
        status["status"] = "active".into();
        if let Some(meta) = &self.active_plan {
            status["plan_id"] = meta.plan_id.into();
            status["admitted_catalog_version"] = meta.admitted_catalog_version.into();
            status["reason"] = serde_json::json!(meta.reason);
            status["source_nodes"] = serde_json::json!(meta.source_nodes);
        } else {
            status["plan_id"] = serde_json::Value::Null;
            status["admitted_catalog_version"] = serde_json::Value::Null;
            status["reason"] = serde_json::Value::Null;
            status["source_nodes"] = serde_json::json!([]);
        }
        Some(status)
    }

    pub(super) fn start_expansion(&mut self, version: u64, plan: StorageExpansion) -> CpResponse {
        let count = self.storage_nodes.len() + 1;
        let next_id = self
            .storage_nodes
            .keys()
            .chain(self.removed_nodes.iter())
            .max()
            .copied()
            .unwrap_or(0)
            + 1;
        let share = self.tablets.len() / count;
        if version != self.catalog_version
            || self.expansion.is_some()
            || !self.stable_pairs()
            || !(VOTERS.len() + 1..=MAX_STORAGE_NODES).contains(&count)
            || plan.node != next_id
            || self.storage_nodes.contains_key(&plan.node)
            || self.removed_nodes.contains(&plan.node)
            || share == 0
            || plan.primaries.len() != share
            || plan.secondaries.len() != share
            || !plan.primaries.is_disjoint(&plan.secondaries)
            || self
                .tablets
                .values()
                .filter(|tablet| plan.includes(tablet.tablet_id))
                .count()
                != 2 * share
        {
            return CpResponse::Rejected("stale or invalid expansion placement".into());
        }
        let source_nodes = self.plan_source_nodes(&plan);
        self.storage_nodes.insert(plan.node, true);
        self.admit_plan(
            plan,
            PlacementPlanKind::Expansion,
            PlacementPlanReason::Expansion,
            source_nodes,
        );
        CpResponse::CatalogVersion(self.catalog_version)
    }

    pub(super) fn expansion_complete(&self) -> bool {
        self.expansion.as_ref().is_some_and(|plan| {
            self.stable_pairs()
                && self
                    .tablets
                    .values()
                    .all(|tablet| !plan.needs_copy(tablet) && !plan.needs_handoff(tablet))
        })
    }

    pub(super) fn finish_expansion(&mut self, node: u64) -> CpResponse {
        if !self.expansion_complete()
            || self.expansion.as_ref().is_none_or(|plan| plan.node != node)
        {
            return CpResponse::Rejected("expansion is not covered yet".into());
        }
        let plan = self
            .expansion
            .take()
            .expect("expansion_complete requires active plan");
        self.settle_active_plan(plan, PlacementPlanOutcome::Completed);
        CpResponse::CatalogVersion(self.catalog_version)
    }
}

impl socket::SocketControlPlane {
    pub(crate) fn peer_rpc(&self) -> &PeerRpc {
        &self.rpc
    }

    pub(crate) fn has_learner(&self, target: u64) -> bool {
        self.voter
            .store
            .inner
            .read()
            .last_membership
            .membership()
            .non_write_voter_ids()
            .any(|id| id == target)
    }

    pub(crate) fn active_storage_nodes(&self) -> Vec<u64> {
        self.voter
            .store
            .inner
            .read()
            .catalog
            .storage_nodes
            .keys()
            .copied()
            .collect()
    }

    pub(crate) fn next_join(&self) -> Option<u64> {
        if !self.voter.is_raft_leader() {
            return None;
        }
        let state = self.voter.store.inner.read();
        let catalog = &state.catalog;
        let count = catalog.storage_nodes.len();
        let next_id = catalog
            .storage_nodes
            .keys()
            .chain(catalog.removed_nodes.iter())
            .max()
            .copied()
            .unwrap_or(0)
            + 1;
        (count >= VOTERS.len()
            && count < MAX_STORAGE_NODES
            && catalog.expansion.is_none()
            && catalog.stable_pairs())
        .then_some(next_id)
    }

    pub(crate) fn add_storage_learner(&self, target: u64, addr: PeerAddr) -> Result<(), String> {
        // Lock order (§3.1): backup_admission permit -> member_ops_gate -> version_gate -> state.
        let _permit = self
            .voter
            .try_acquire_proposal_permit()
            .map_err(|error| error.to_string())?;
        let _member_ops = self.voter.member_ops_gate.lock();
        if self.has_learner(target) || self.next_join() != Some(target) {
            return Ok(());
        }
        let raft = self.voter.raft.clone();
        let node = BasicNode {
            addr: addr.to_string(),
        };
        // A learner must run the cluster version in force: Raft cannot drop it once it is in
        // the log, and a build that cannot apply the log stops.
        let _version_gate = self.voter.version_gate.lock();
        self.voter.check_join_under_version_gate(NodeId(target))?;
        self.voter
            .executor
            .run_sync(async move {
                tokio::time::timeout(
                    Duration::from_secs(4),
                    raft.add_learner(target, node, false),
                )
                .await
            })
            .map_err(|error| error.to_string())?
            .map_err(|_| "learner membership timed out".to_string())?
            .map_err(|error| error.to_string())?;
        Ok(())
    }

    pub(crate) fn begin_expansion(
        &self,
        target: u64,
        loads: &BTreeMap<u64, u64>,
    ) -> Result<(), String> {
        let permit = self
            .voter
            .try_acquire_proposal_permit()
            .map_err(|error| error.to_string())?;
        let _member_ops = self.voter.member_ops_gate.lock();
        if !self.has_learner(target) || self.next_join() != Some(target) {
            return Ok(());
        }
        let catalog = self.voter.store.catalog_snapshot();
        super::rebalance::target_safe_for_new_placement(
            target,
            &catalog,
            &self.voter.slow_disk,
            &self.voter.disk_watermarks,
            self.voter.clock.now(),
        )?;
        let plan = StorageExpansion::placement(&catalog, target, loads);
        self.voter
            .propose_with_permit(
                &permit,
                CpRequest::BeginExpansion {
                    version: catalog.catalog_version,
                    plan,
                },
            )
            .map_err(|error| error.to_string())?;
        tracing::info!(storage_nodes = target, "began online expansion");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expansion_placement_uses_active_storage_node_count_after_removal_hole() {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(4, 32).unwrap() {
            catalog
                .insert_tablet_spec(&SerTabletSpec::from(&spec))
                .unwrap();
        }
        // Evacuate node 4 onto {1, 2, 3}, drain it, and remove it from catalog.
        for tablet in catalog.tablets.values_mut() {
            if tablet.primary == 4 {
                tablet.primary = if tablet.secondary == Some(1) { 2 } else { 1 };
            }
            if tablet.secondary == Some(4) {
                tablet.secondary = Some(if tablet.primary == 1 { 2 } else { 1 });
            }
            assert_ne!(Some(tablet.primary), tablet.secondary);
        }
        assert!(matches!(
            catalog.apply_request(CpRequest::SetNodeDrain {
                node_id: 4,
                draining: true,
            }),
            CpResponse::CatalogVersion(_)
        ));
        let members: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
        let voters: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::RemoveStorageNode { node_id: 4 },
                &members,
                &voters
            ),
            CpResponse::CatalogVersion(_)
        ));
        assert_eq!(catalog.storage_nodes.len(), 3);
        assert_eq!(catalog.removed_nodes, BTreeSet::from([4]));

        // Next node ID is 5 due to removed node 4 hole, while active count after join is 3 + 1 = 4.
        let plan = StorageExpansion::placement(&catalog, 5, &BTreeMap::new());
        assert_eq!(plan.node, 5);
        assert_eq!(
            plan.primaries.len(),
            8,
            "share denominator must be storage_nodes.len() + 1 = 4, not node_id = 5"
        );
        assert_eq!(plan.secondaries.len(), 8);
        let version = catalog.catalog_version;
        let reply = catalog.start_expansion(version, plan);
        assert!(
            matches!(reply, CpResponse::CatalogVersion(_)),
            "start_expansion must accept placement after node-ID hole: {reply:?}"
        );
    }

    #[test]
    fn target_safety_check_blocks_high_critical_unknown_and_slow_expansion_targets() {
        let catalog = CpReplicatedCatalog::default();
        let slow = slow_disk::SlowDiskMonitor::default();
        let disk = disk_watermarks::DiskWatermarkMonitor::default();
        let t0 = MonoInstant(10_000_000_000);
        let report_pct = |pct: f64| {
            let total = 100_000_000_000u64;
            let avail = ((total as f64) * ((100.0 - pct) / 100.0)).round() as u64;
            disk_watermarks::DiskUsageReport {
                total_bytes: total,
                available_bytes: avail,
            }
        };

        // Missing disk report -> rejected.
        assert!(rebalance::target_safe_for_new_placement(5, &catalog, &slow, &disk, t0).is_err());
        // High disk watermark -> rejected.
        disk.record(NodeId(5), t0, report_pct(88.0));
        assert!(rebalance::target_safe_for_new_placement(5, &catalog, &slow, &disk, t0).is_err());
        // Critical disk watermark -> rejected.
        disk.record(
            NodeId(5),
            MonoInstant(t0.0 + 1_000_000_000),
            report_pct(96.0),
        );
        assert!(rebalance::target_safe_for_new_placement(
            5,
            &catalog,
            &slow,
            &disk,
            MonoInstant(t0.0 + 1_000_000_000),
        )
        .is_err());
        // Healthy disk report -> accepted.
        let t_ok = MonoInstant(t0.0 + 2_000_000_000);
        disk.record(NodeId(5), t_ok, report_pct(40.0));
        assert!(rebalance::target_safe_for_new_placement(5, &catalog, &slow, &disk, t_ok).is_ok());
    }

    #[test]
    fn placement_plan_ids_are_monotonic_and_track_full_lifecycle_and_history_cap() {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(3, 8).unwrap() {
            catalog
                .insert_tablet_spec(&SerTabletSpec::from(&spec))
                .unwrap();
        }
        // Start with tablet 1 owned by (primary=2, secondary=1).
        {
            let t1 = catalog.tablets.get_mut(&(0, 1)).unwrap();
            t1.primary = 2;
            t1.secondary = Some(1);
            t1.primary_caught_up = true;
            t1.secondary_caught_up = true;
        }
        assert_eq!(catalog.last_plan_id, 0);
        assert!(catalog.active_plan.is_none());
        assert!(catalog.last_completed_plan.is_none());
        assert!(catalog.plan_history.is_empty());

        // Rejected admission must NOT advance last_plan_id.
        let bad_plan = StorageExpansion {
            node: 3,
            primaries: BTreeSet::new(),
            secondaries: BTreeSet::from([1]),
        };
        assert!(matches!(
            catalog.start_rebalance(catalog.catalog_version + 99, bad_plan.clone()),
            CpResponse::Rejected(_)
        ));
        assert_eq!(catalog.last_plan_id, 0);
        assert!(catalog.active_plan.is_none());

        // Admit plan 1: move tablet 1 secondary from node 1 -> node 3.
        let ver_before = catalog.catalog_version;
        assert_eq!(
            catalog.start_rebalance(ver_before, bad_plan.clone()),
            CpResponse::CatalogVersion(ver_before + 1)
        );
        let admitted_v1 = catalog.catalog_version;
        assert_eq!(catalog.last_plan_id, 1);
        let active = catalog.active_plan.as_ref().expect("active plan recorded");
        assert_eq!(active.plan_id, 1);
        assert_eq!(active.kind, PlacementPlanKind::Rebalance);
        assert_eq!(active.reason, PlacementPlanReason::Rebalance);
        assert_eq!(active.admitted_catalog_version, admitted_v1);
        assert_eq!(active.source_nodes, BTreeSet::from([1]));
        let exp_status = catalog.expansion_status().expect("expansion status");
        assert_eq!(exp_status["plan_id"], 1);
        assert_eq!(exp_status["admitted_catalog_version"], admitted_v1);
        assert_eq!(exp_status["status"], "active");
        assert_eq!(exp_status["kind"], "rebalance");
        assert_eq!(exp_status["reason"], "rebalance");
        assert_eq!(exp_status["source_nodes"], serde_json::json!([1]));

        // Simulate reconfigure -> retain donor -> coverage -> retire donor -> finish.
        {
            let t1 = catalog.tablets.get_mut(&(0, 1)).unwrap();
            t1.secondary = Some(3);
            t1.epoch += 1;
            t1.allocated_epoch = t1.epoch;
            t1.committed_seq = 10;
            t1.primary_verified_seq = Some(8);
            t1.secondary_verified_seq = None;
            t1.secondary_caught_up = false;
            t1.backfill_started = true;
            t1.retained_donors.insert(
                1,
                CpRetainedDonor {
                    node_id: 1,
                    max_donatable_seq: 10,
                    covered_time_bounds: None,
                    is_migration_source: false,
                    from_seq: 1,
                },
            );
        }
        catalog.catalog_version += 1; // reconfigure
        assert!(matches!(
            catalog.finish_expansion(3),
            CpResponse::Rejected(_)
        ));
        assert_eq!(catalog.active_plan.as_ref().unwrap().plan_id, 1);

        // Both primary and secondary coverage arrive (+2 versions), still has retained donor.
        {
            let t1 = catalog.tablets.get_mut(&(0, 1)).unwrap();
            t1.primary_verified_seq = Some(10);
            t1.secondary_verified_seq = Some(10);
            t1.secondary_caught_up = true;
            t1.backfill_started = false;
        }
        catalog.catalog_version += 2;
        assert!(matches!(
            catalog.finish_expansion(3),
            CpResponse::Rejected(_)
        ));

        // Retire donor (+1 version), then FinishExpansion (+1 version).
        catalog
            .tablets
            .get_mut(&(0, 1))
            .unwrap()
            .retained_donors
            .clear();
        catalog.catalog_version += 1;
        let pre_finish_ver = catalog.catalog_version;
        assert_eq!(
            catalog.finish_expansion(3),
            CpResponse::CatalogVersion(pre_finish_ver + 1)
        );
        assert!(catalog.expansion.is_none());
        assert!(catalog.active_plan.is_none());
        assert_eq!(catalog.last_plan_id, 1);
        let done = catalog
            .last_completed_plan
            .as_ref()
            .expect("last_completed_plan recorded");
        assert_eq!(done.plan_id, 1);
        assert_eq!(done.outcome, PlacementPlanOutcome::Completed);
        assert_eq!(done.kind, PlacementPlanKind::Rebalance);
        assert_eq!(done.node, 3);
        assert_eq!(done.secondaries, BTreeSet::from([1]));
        assert_eq!(done.source_nodes, BTreeSet::from([1]));
        assert_eq!(done.admitted_catalog_version, Some(admitted_v1));
        assert_eq!(done.completed_catalog_version, pre_finish_ver + 1);
        assert_eq!(catalog.plan_history.len(), 1);

        // Run more plans past MAX_PLAN_HISTORY to verify monotonic IDs and bounded history.
        for round in 2..=(MAX_PLAN_HISTORY as u64 + 3) {
            let target = if round % 2 == 0 { 1 } else { 3 };
            let plan = StorageExpansion {
                node: target,
                primaries: BTreeSet::new(),
                secondaries: BTreeSet::from([1]),
            };
            let v = catalog.catalog_version;
            assert_eq!(
                catalog.start_rebalance(v, plan),
                CpResponse::CatalogVersion(v + 1)
            );
            assert_eq!(catalog.last_plan_id, round);
            assert_eq!(catalog.active_plan.as_ref().unwrap().plan_id, round);
            catalog.tablets.get_mut(&(0, 1)).unwrap().secondary = Some(target);
            assert!(matches!(
                catalog.finish_expansion(target),
                CpResponse::CatalogVersion(_)
            ));
        }
        let expected_last = MAX_PLAN_HISTORY as u64 + 3;
        assert_eq!(catalog.last_plan_id, expected_last);
        assert_eq!(catalog.plan_history.len(), MAX_PLAN_HISTORY);
        assert_eq!(
            catalog.plan_history.first().unwrap().plan_id,
            expected_last - MAX_PLAN_HISTORY as u64 + 1
        );
        assert_eq!(catalog.plan_history.last().unwrap().plan_id, expected_last);
        assert_eq!(
            catalog.last_completed_plan.as_ref().unwrap().plan_id,
            expected_last
        );
    }

    #[test]
    fn legacy_catalog_json_without_plan_fields_deserializes_cleanly() {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(3, 4).unwrap() {
            catalog
                .insert_tablet_spec(&SerTabletSpec::from(&spec))
                .unwrap();
        }
        // Baseline catalog without plans omits all new optional fields.
        let baseline_json = serde_json::to_value(&catalog).unwrap();
        let obj = baseline_json.as_object().unwrap();
        assert!(!obj.contains_key("last_plan_id"));
        assert!(!obj.contains_key("active_plan"));
        assert!(!obj.contains_key("last_completed_plan"));
        assert!(!obj.contains_key("plan_history"));
        let decoded: CpReplicatedCatalog = serde_json::from_value(baseline_json).unwrap();
        assert_eq!(decoded, catalog);

        // Legacy snapshot that had an active `expansion` but none of the new plan fields.
        let mut legacy = serde_json::to_value(&catalog).unwrap();
        legacy["expansion"] = serde_json::json!({
            "node": 3,
            "primaries": [],
            "secondaries": [1],
        });
        let mut restored: CpReplicatedCatalog =
            serde_json::from_value(legacy).expect("legacy active expansion must deserialize");
        assert_eq!(restored.last_plan_id, 0);
        assert!(restored.active_plan.is_none());
        let exp_status = restored.expansion_status().expect("status present");
        assert_eq!(exp_status["kind"], "rebalance");
        assert_eq!(exp_status["status"], "active");
        assert!(
            exp_status["plan_id"].is_null(),
            "legacy in-flight expansion without metadata must not fabricate a plan_id"
        );
        // Completing the restored legacy expansion still records a valid completed plan.
        let t1 = restored.tablets.get_mut(&(0, 1)).unwrap();
        t1.primary = 2;
        t1.secondary = Some(3);
        assert!(matches!(
            restored.finish_expansion(3),
            CpResponse::CatalogVersion(_)
        ));
        let done = restored.last_completed_plan.as_ref().unwrap();
        assert_eq!(done.plan_id, 1);
        assert_eq!(done.admitted_catalog_version, None);
        assert_eq!(done.outcome, PlacementPlanOutcome::Completed);
    }
}

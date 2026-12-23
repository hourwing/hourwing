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
        self.storage_nodes.insert(plan.node, true);
        self.expansion = Some(plan);
        self.catalog_version += 1;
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
        self.expansion = None;
        self.catalog_version += 1;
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
}

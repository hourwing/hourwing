// SPDX-License-Identifier: Apache-2.0
//! Product RF=2 recovery. Both disk operations are authorized by a committed intent.
//! Publication is a separate compare-and-swap after the designated target's durable receipt.

use super::*;
use crate::peer_rpc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildId {
    pub group: u32,
    pub tablet: u64,
    pub epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TabletRebuild {
    pub id: RebuildId,
    pub primary: u64,
    pub secondary: u64,
    pub minimum_cut: u64,
    pub copying: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RebuildCommand {
    Freeze(Vec<TabletRebuild>),
    Authorize(Vec<RebuildId>),
    Installed {
        id: RebuildId,
        target: u64,
        cut: u64,
    },
}

impl CpTabletRecord {
    fn can_rebuild_from(&self, source: u64) -> bool {
        self.secondary.is_some()
            && self.rebuild.is_none()
            && self.active_migration.is_none()
            && self.epoch == self.allocated_epoch
            && self.member_is_verified_through_committed(source) == Some(true)
    }
}

impl CpReplicatedCatalog {
    fn pending(&self, id: RebuildId) -> Option<TabletRebuild> {
        self.tablets
            .get(&(id.group, id.tablet))?
            .rebuild
            .filter(|p| p.id == id)
    }

    fn plan_tablet_changes(
        &self,
        live: &BTreeSet<u64>,
        missing: &BTreeSet<u64>,
        vol: &LeaderVolatileMemory,
        now: MonoInstant,
        timing: LeaseTimingConfig,
    ) -> (Vec<TabletRebuild>, Vec<RebuildId>) {
        let mut freeze = Vec::new();
        let mut copy = Vec::new();
        for t in self.tablets.values() {
            let tid = TabletId(t.tablet_id);
            if let Some(plan) = t.rebuild {
                if !plan.copying
                    && vol.primary_leases.get(&tid).is_none_or(|lease| {
                        now.0
                            >= lease
                                .last_grant_mono
                                .0
                                .saturating_add(timing.planned_switch_lease_wait_ns())
                    })
                {
                    copy.push(plan.id);
                }
                continue;
            }
            let Some(sec) = t.secondary else { continue };
            let source = if missing.contains(&t.primary) && live.contains(&sec) {
                sec
            } else if missing.contains(&sec) && live.contains(&t.primary) {
                t.primary
            } else {
                continue;
            };
            if !t.can_rebuild_from(source) {
                continue;
            }
            let Some(&target) = live.iter().find(|&&n| n != sec && n != t.primary) else {
                continue;
            };
            let Some(epoch) = t.allocated_epoch.checked_add(1) else {
                continue;
            };
            let mut minimum_cut = t.committed_seq;
            for member in [t.primary, sec] {
                if let Some(&wm) =
                    vol.watermarks
                        .get(&(ScopeGroupId(t.scope_group), tid, NodeId(member)))
                {
                    minimum_cut = minimum_cut.max(wm);
                }
            }
            freeze.push(TabletRebuild {
                id: RebuildId {
                    group: t.scope_group,
                    tablet: t.tablet_id,
                    epoch,
                },
                primary: source,
                secondary: target,
                minimum_cut,
                copying: false,
            });
        }
        (freeze, copy)
    }

    pub(super) fn apply_product_rebuild(&mut self, cmd: RebuildCommand) -> CpResponse {
        match cmd {
            RebuildCommand::Freeze(plans) => {
                // Validate the entire batch before changing any tablet.
                let mut tablets = BTreeSet::new();
                for p in &plans {
                    let Some(t) = self.tablets.get(&(p.id.group, p.id.tablet)) else {
                        return CpResponse::Rejected("unknown rebuild tablet".into());
                    };
                    if p.copying
                        || !tablets.insert((p.id.group, p.id.tablet))
                        || !t.can_rebuild_from(p.primary)
                        || t.epoch.checked_add(1) != Some(p.id.epoch)
                        || t.member_is_verified_through_committed(p.secondary)
                            .is_some()
                        || !self.storage_nodes.contains_key(&p.secondary)
                        || p.minimum_cut < t.committed_seq
                    {
                        return CpResponse::Rejected(
                            "invalid rebuild source, target, epoch or cut".into(),
                        );
                    }
                }
                for plan in plans {
                    let t = self
                        .tablets
                        .get_mut(&(plan.id.group, plan.id.tablet))
                        .expect("freeze batch validated against the same tablet map");
                    t.rebuild = Some(plan);
                    t.allocated_epoch = plan.id.epoch;
                }
            }
            RebuildCommand::Authorize(ids) => {
                if ids
                    .iter()
                    .any(|&id| self.pending(id).is_none_or(|p| p.copying))
                {
                    return CpResponse::Rejected("obsolete rebuild authorization".into());
                }
                for id in ids {
                    self.tablets
                        .get_mut(&(id.group, id.tablet))
                        .and_then(|t| t.rebuild.as_mut())
                        .expect("authorization batch validated against the same pending rebuilds")
                        .copying = true;
                }
            }
            RebuildCommand::Installed { id, target, cut } => {
                let Some(t) = self.tablets.get_mut(&(id.group, id.tablet)) else {
                    return CpResponse::Rejected("unknown rebuild tablet".into());
                };
                let Some(plan) = t.rebuild.filter(|p| p.id == id) else {
                    return CpResponse::Rejected("obsolete rebuild receipt".into());
                };
                if !plan.copying || target != plan.secondary || cut < plan.minimum_cut {
                    return CpResponse::Rejected("incomplete rebuild receipt".into());
                }
                t.epoch = id.epoch;
                t.primary = plan.primary;
                t.secondary = Some(target);
                t.committed_seq = cut;
                t.primary_verified_seq = Some(cut);
                t.secondary_verified_seq = Some(cut);
                t.primary_caught_up = true;
                t.secondary_caught_up = true;
                t.primary_pending_time_ranges.clear();
                t.secondary_pending_time_ranges.clear();
                t.secondary_backfill_cut_seq = 0;
                t.backfill_donor_node = None;
                t.retained_donors.remove(&target);
                t.retained_donors.remove(&plan.primary);
                t.rebuild = None;
                self.failovers_completed = self.failovers_completed.saturating_add(1);
            }
        }
        self.catalog_version = self.catalog_version.saturating_add(1);
        CpResponse::CatalogVersion(self.catalog_version)
    }
}

impl socket::SocketControlPlane {
    pub(crate) fn plan_product_rebuilds(&self) -> Result<(), ControlPlaneError> {
        let v = &self.voter;
        if !v.is_raft_leader() {
            return Ok(());
        }
        let now = v.clock.now();
        let (majority, term, silence) = v.refresh_quorum_contact(now);
        if !majority || silence > 0 {
            return Ok(());
        }
        let vol = v.volatile.lock();
        let state = v.store.inner.read();
        let catalog = &state.catalog;
        if vol.observed_leader_term != term {
            return Ok(());
        }
        let Some(gate) = &vol.epoch_gate else {
            return Ok(());
        };
        let elected = gate
            .silence_ready_at()
            .0
            .saturating_sub(v.lease_timing.leader_silence_duration_ns());
        let mut live = BTreeSet::new();
        let mut missing = BTreeSet::new();
        for &nid in catalog.storage_nodes.keys() {
            let seen = vol.heartbeat_seen_mono.get(&NodeId(nid));
            if now.0.saturating_sub(seen.map_or(elected, |s| s.0)) > v.lease_timing.t_detect_ns {
                missing.insert(nid);
            } else if seen.is_some() {
                live.insert(nid);
            }
        }
        let (freeze, copy) =
            catalog.plan_tablet_changes(&live, &missing, &vol, now, v.lease_timing);
        let membership: Vec<_> = catalog
            .storage_nodes
            .iter()
            .filter_map(|(&id, &healthy)| {
                ((healthy && missing.contains(&id)) || (!healthy && live.contains(&id)))
                    .then_some((id, !healthy))
            })
            .collect();
        drop(state);
        drop(vol);
        if !copy.is_empty() {
            v.propose(CpRequest::ProductRebuild(RebuildCommand::Authorize(copy)))?;
        }
        if !freeze.is_empty() {
            v.propose(CpRequest::ProductRebuild(RebuildCommand::Freeze(freeze)))?;
        }
        for (node_id, healthy) in membership {
            v.propose(CpRequest::SetNodeMembership { node_id, healthy })?;
        }
        Ok(())
    }

    pub(crate) fn copy_plan(&self, id: RebuildId) -> Option<(TabletRebuild, u64)> {
        let state = self.voter.store.inner.read();
        let tablet = state.catalog.tablets.get(&(id.group, id.tablet))?;
        let plan = tablet.rebuild.filter(|p| p.id == id && p.copying)?;
        Some((plan, tablet.primary))
    }

    /// Keep the Raft store lock only while selecting work. Never clone the tenant catalog
    /// or hold a Raft lock across data transfer, disk I/O or proposals.
    pub(crate) fn local_rebuild_work(
        &self,
        node: NodeId,
        fenced_epoch: impl Fn(TabletId) -> Option<Epoch>,
    ) -> (Vec<TabletRebuild>, Vec<(TabletId, Epoch)>) {
        let state = self.voter.store.inner.read();
        let mut installs = Vec::new();
        let mut fences = Vec::new();
        for tablet in state.catalog.tablets.values() {
            let tid = TabletId(tablet.tablet_id);
            if let Some(p) = tablet
                .rebuild
                .filter(|p| p.copying && p.secondary == node.0)
            {
                installs.push(p);
            } else if tablet.primary != node.0
                && tablet.secondary != Some(node.0)
                && fenced_epoch(tid).is_some_and(|e| e.0 < tablet.epoch)
            {
                fences.push((tid, Epoch(tablet.epoch)));
            }
        }
        (installs, fences)
    }

    pub(crate) fn record_installed(
        &self,
        target: u64,
        id: RebuildId,
        cut: u64,
    ) -> Result<(), String> {
        match self
            .voter
            .propose(CpRequest::ProductRebuild(RebuildCommand::Installed {
                id,
                target,
                cut,
            }))
            .map_err(|e| e.to_string())?
        {
            CpResponse::CatalogVersion(_) => Ok(()),
            CpResponse::Rejected(reason) => Err(reason),
            other => Err(format!("unexpected rebuild receipt response: {other:?}")),
        }
    }

    pub(crate) fn report_installed(&self, id: RebuildId, cut: u64) -> Result<(), String> {
        let leader = self
            .voter
            .raft_metrics()
            .current_leader
            .ok_or("no Raft leader")?;
        if leader == self.voter.voter_id.0 {
            self.record_installed(leader, id, cut)
        } else {
            self.rpc
                .call(leader, peer_rpc::REBUILD_INSTALLED, &(id, cut))
                .map_err(|e| e.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebuild_planner_skips_ineligible_tablets_and_drains_the_last_lease() {
        let mut catalog = CpReplicatedCatalog::default();
        let mut vol = LeaderVolatileMemory::new();
        let timing = LeaseTimingConfig::default();
        for spec in crate::runtime::build_uniform_shared_specs(3, 4).unwrap() {
            let mut spec = SerTabletSpec::from(&spec);
            spec.primary = 1;
            spec.secondary = Some(2);
            catalog.insert_tablet_spec(&spec).unwrap();
        }
        catalog.storage_nodes.insert(3, true);
        catalog.tablets.get_mut(&(0, 1)).unwrap().active_migration = Some(CpMigrationRecord {
            source_node: 1,
            target_node: 3,
            companion_node: 2,
            migrating_primary: true,
            start_epoch: 1,
            phase: CpMigrationPhase::LearnerCatchingUp {
                snapshot_cut_seq: 0,
            },
        });
        catalog.tablets.get_mut(&(0, 2)).unwrap().allocated_epoch = 2;
        catalog
            .tablets
            .get_mut(&(0, 3))
            .unwrap()
            .primary_verified_seq = None;
        let live = BTreeSet::from([1, 3]);
        let missing = BTreeSet::from([2]);
        let granted = MonoInstant(1_000_000_000);
        let (freeze, copy) = catalog.plan_tablet_changes(&live, &missing, &vol, granted, timing);
        assert!(copy.is_empty());
        assert_eq!(freeze.iter().map(|p| p.id.tablet).collect::<Vec<_>>(), [4]);
        let id = freeze[0].id;
        assert!(matches!(
            catalog.apply_product_rebuild(RebuildCommand::Freeze(freeze)),
            CpResponse::CatalogVersion(_)
        ));
        assert!(vol.renew_primary_lease(TabletId(4), NodeId(1), Epoch(1), granted));
        assert!(vol.renew_primary_lease(
            TabletId(4),
            NodeId(1),
            Epoch(1),
            MonoInstant(granted.0 - 10_000)
        ));
        let safe_after = granted.0 + timing.planned_switch_lease_wait_ns();
        assert!(catalog
            .plan_tablet_changes(&live, &missing, &vol, MonoInstant(safe_after - 1), timing)
            .1
            .is_empty());
        assert_eq!(
            catalog
                .plan_tablet_changes(&live, &missing, &vol, MonoInstant(safe_after), timing)
                .1,
            [id]
        );
    }

    #[test]
    fn rebuild_survives_snapshot_and_requires_matching_durable_receipt() {
        let mut catalog = CpReplicatedCatalog::default();
        catalog
            .insert_tablet_spec(&SerTabletSpec {
                scope_group: 0,
                tablet_id: 1,
                slot_start: 0,
                slot_end_inclusive: SlotRange::ALL.end_inclusive,
                epoch: 1,
                primary: 1,
                secondary: Some(2),
            })
            .unwrap();
        catalog.storage_nodes.insert(3, true);
        let id = RebuildId {
            group: 0,
            tablet: 1,
            epoch: 2,
        };
        let plan = TabletRebuild {
            id,
            primary: 2,
            secondary: 3,
            minimum_cut: 7,
            copying: false,
        };
        let freeze = RebuildCommand::Freeze(vec![plan]);
        assert!(matches!(
            catalog.apply_product_rebuild(freeze.clone()),
            CpResponse::CatalogVersion(_)
        ));
        let mut catalog: CpReplicatedCatalog =
            serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
        assert!(matches!(
            catalog.apply_product_rebuild(freeze),
            CpResponse::Rejected(_)
        ));
        let finish = |target, cut| RebuildCommand::Installed { id, target, cut };
        assert!(matches!(
            catalog.apply_product_rebuild(finish(3, 8)),
            CpResponse::Rejected(_)
        ));
        let overlay = VolatileLeaderOverlay {
            default_genesis_lease_valid: true,
            ..Default::default()
        };
        let snap = catalog.build_routing_snapshot(&overlay).unwrap();
        let old = &snap.group_topology(ScopeGroupId(0)).unwrap().tablets()[0];
        assert!(!old.primary.read_lease_valid);
        assert_eq!((old.epoch, old.primary.node_id), (Epoch(1), NodeId(1)));
        assert!(matches!(
            catalog.apply_product_rebuild(RebuildCommand::Authorize(vec![id])),
            CpResponse::CatalogVersion(_)
        ));
        for (target, cut) in [(1, 8), (2, 8), (3, 6)] {
            assert!(matches!(
                catalog.apply_product_rebuild(finish(target, cut)),
                CpResponse::Rejected(_)
            ));
        }
        let mut catalog: CpReplicatedCatalog =
            serde_json::from_slice(&serde_json::to_vec(&catalog).unwrap()).unwrap();
        assert!(matches!(
            catalog.apply_product_rebuild(finish(3, 8)),
            CpResponse::CatalogVersion(_)
        ));
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!(
            (t.epoch, t.primary, t.secondary, t.committed_seq),
            (2, 2, Some(3), 8)
        );
        assert!(
            t.primary_is_verified_through_committed()
                && t.secondary_is_verified_through_committed()
        );
        assert!(t.rebuild.is_none());
        assert!(matches!(
            catalog.apply_product_rebuild(finish(3, 8)),
            CpResponse::Rejected(_)
        ));
        assert_eq!(catalog.failovers_completed, 1);
    }
}

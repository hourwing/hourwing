// SPDX-License-Identifier: Apache-2.0
//! Restore the distribution after failover. No membership or tablet identity changes.
//! The leader selects a bounded batch. Followers validate the source, destination
//! and batch size against their own catalog before recording the placement intent.
use super::*;

const MAX_MOVES: usize = 32;

#[derive(Debug, PartialEq, Eq)]
struct Transfer {
    from: u64,
    to: u64,
    primary: bool,
    limit: usize,
}

impl Transfer {
    fn accepts(&self, tablet: &CpTabletRecord) -> bool {
        if self.primary {
            tablet.primary == self.from
        } else {
            tablet.secondary == Some(self.from) && tablet.primary != self.to
        }
    }

    fn choose(catalog: &CpReplicatedCatalog) -> Option<Self> {
        let mut primaries: BTreeMap<_, usize> =
            catalog.storage_nodes.keys().map(|id| (*id, 0)).collect();
        let mut secondaries = primaries.clone();
        let mut pairs = BTreeMap::<(u64, u64), usize>::new();
        for tablet in catalog.tablets.values() {
            let secondary = tablet.secondary?;
            *primaries.get_mut(&tablet.primary)? += 1;
            *secondaries.get_mut(&secondary)? += 1;
            *pairs.entry((tablet.primary, secondary)).or_default() += 1;
        }
        for (primary, counts) in [(true, &primaries), (false, &secondaries)] {
            let high = *counts.values().max()?;
            let low = *counts.values().min()?;
            if high <= low + 1 {
                continue;
            }
            // Prefer promotions of a local full copy. A backup cannot move
            // onto the same host as its primary.
            let mut best = None;
            for (&from, &owned) in counts {
                if owned != high {
                    continue;
                }
                for (&to, &current) in counts {
                    if current != low {
                        continue;
                    }
                    let available = if primary {
                        pairs.get(&(from, to)).copied().unwrap_or(0)
                    } else {
                        owned - pairs.get(&(to, from)).copied().unwrap_or(0)
                    };
                    if !primary && available == 0 {
                        continue;
                    }
                    if best.is_none_or(|(copies, _, _)| available > copies) {
                        best = Some((available, from, to));
                    }
                }
            }
            if let Some((available, from, to)) = best {
                // Do not empty one donor below its fair share just because
                // more than one node needs to contribute to an empty peer.
                let tablets = catalog.tablets.len();
                let limit = ((high - low) / 2)
                    .min(high - tablets / counts.len())
                    .min(tablets.div_ceil(counts.len()) - low)
                    .min(MAX_MOVES);
                return Some(Self {
                    from,
                    to,
                    primary,
                    limit: if primary { limit } else { limit.min(available) },
                });
            }
            // All surplus backups are paired with the sole lightest node.
            // Primaries are already even, so no other node can be full of
            // that node's copies too. Shift one backup to expose a new
            // eligible destination for the next pass.
            let to = *counts.iter().find(|(_, n)| **n == low)?.0;
            let from = *counts
                .iter()
                .find(|(id, n)| {
                    **n == low + 1 && **n > pairs.get(&(to, **id)).copied().unwrap_or(0)
                })?
                .0;
            return Some(Self {
                from,
                to,
                primary: false,
                limit: 1,
            });
        }
        None
    }

    fn select(
        &self,
        catalog: &CpReplicatedCatalog,
        loads: &BTreeMap<u64, u64>,
    ) -> StorageExpansion {
        let mut candidates = Vec::new();
        let mut source = 0u64;
        let mut target = 0u64;
        for tablet in catalog.tablets.values() {
            let weight = loads.get(&tablet.tablet_id).copied().unwrap_or_default();
            if tablet.primary == self.from {
                source = source.saturating_add(weight);
            }
            if tablet.primary == self.to {
                target = target.saturating_add(weight);
            }
            if self.accepts(tablet) {
                candidates.push((tablet.tablet_id, weight, tablet.secondary == Some(self.to)));
            }
        }
        let mut remaining = source.saturating_sub(target) / 2;
        let mut plan = StorageExpansion {
            node: self.to,
            primaries: BTreeSet::new(),
            secondaries: BTreeSet::new(),
        };
        for left in (1..=self.limit).rev() {
            let ideal = remaining / left as u64;
            let Some((index, _)) =
                candidates
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, (id, weight, local))| {
                        (
                            !*local,
                            if self.primary {
                                weight.abs_diff(ideal)
                            } else {
                                *weight
                            },
                            *id,
                        )
                    })
            else {
                break;
            };
            let (id, weight, _) = candidates.swap_remove(index);
            if self.primary {
                plan.primaries.insert(id);
                remaining = remaining.saturating_sub(weight);
            } else {
                plan.secondaries.insert(id);
            }
        }
        plan
    }
}

impl CpReplicatedCatalog {
    pub(super) fn start_rebalance(&mut self, version: u64, plan: StorageExpansion) -> CpResponse {
        let valid = self.catalog_version == version
            && self.expansion.is_none()
            && self.stable_pairs()
            && Transfer::choose(self).is_some_and(|transfer| {
                plan.node == transfer.to
                    && plan.primaries.len() == if transfer.primary { transfer.limit } else { 0 }
                    && plan.secondaries.len() == if transfer.primary { 0 } else { transfer.limit }
                    && self
                        .tablets
                        .values()
                        .filter(|tablet| {
                            transfer.accepts(tablet) && plan.includes(tablet.tablet_id)
                        })
                        .count()
                        == transfer.limit
            });
        if !valid {
            return CpResponse::Rejected("stale or invalid rebalance placement".into());
        }
        self.expansion = Some(plan);
        self.catalog_version += 1;
        CpResponse::CatalogVersion(self.catalog_version)
    }
}

impl socket::SocketControlPlane {
    /// A probe is only advisory. Recheck the same version, term and installed
    /// epochs after collecting loads and before committing the plan.
    pub(crate) fn rebalance_candidate(&self) -> Option<(u64, u64, usize)> {
        let voter = &self.voter;
        if !voter.is_raft_leader() {
            return None;
        }
        let now = voter.clock.now();
        let vol = voter.volatile.lock();
        let state = voter.store.inner.read();
        let catalog = &state.catalog;
        if catalog.expansion.is_some()
            || state
                .last_membership
                .membership()
                .non_write_voter_ids()
                .any(|id| !catalog.storage_nodes.contains_key(&id))
            || !catalog.stable_pairs()
            || vol.epoch_gate.is_none()
            || vol.silence_remaining_ns(now) > 0
            || !vol.departing.is_empty()
            || catalog.storage_nodes.len()
                != vol
                    .up_nodes(catalog, now, voter.lease_timing.t_detect_ns)
                    .len()
            || !catalog.tablets.values().all(|tablet| {
                let tid = TabletId(tablet.tablet_id);
                let installed =
                    |node| vol.installed.get(&(tid, NodeId(node))) == Some(&Epoch(tablet.epoch));
                installed(tablet.primary)
                    && tablet.secondary.is_some_and(installed)
                    && vol.primary_leases.get(&tid).is_some_and(|lease| {
                        lease.holder == NodeId(tablet.primary)
                            && lease.epoch == Epoch(tablet.epoch)
                            && lease.revoked_at_mono.is_none()
                    })
            })
        {
            return None;
        }
        Transfer::choose(catalog)?;
        Some((
            vol.observed_leader_term,
            catalog.catalog_version,
            catalog.storage_nodes.len(),
        ))
    }

    pub(crate) fn begin_rebalance(
        &self,
        expected: (u64, u64, usize),
        loads: &BTreeMap<u64, u64>,
    ) -> Result<(), String> {
        let _planning = self.planning.lock();
        let (majority, term, silence) = self.voter.refresh_quorum_contact(self.voter.clock.now());
        if !majority
            || term != expected.0
            || silence != 0
            || self.rebalance_candidate() != Some(expected)
        {
            return Ok(());
        }
        let plan = {
            let state = self.voter.store.inner.read();
            let catalog = &state.catalog;
            if catalog.catalog_version != expected.1 {
                return Ok(());
            }
            let Some(transfer) = Transfer::choose(catalog) else {
                return Ok(());
            };
            transfer.select(catalog, loads)
        };
        let description = (plan.node, plan.primaries.len(), plan.secondaries.len());
        let reply = self
            .voter
            .propose(CpRequest::BeginRebalance {
                version: expected.1,
                plan,
            })
            .map_err(|error| error.to_string())?;
        if matches!(reply, CpResponse::CatalogVersion(_)) {
            eprintln!(
                "hourwing: redistributing {} primary and {} secondary tablets to node {}",
                description.1, description.2, description.0
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn initial(nodes: u64, tablets: u16) -> CpReplicatedCatalog {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(nodes as usize, tablets).unwrap() {
            catalog
                .insert_tablet_spec(&SerTabletSpec::from(&spec))
                .unwrap();
        }
        catalog
    }

    #[test]
    fn even_roles_do_not_move_and_stale_or_unverified_plans_are_rejected() {
        let mut state = initial(3, 16);
        assert!(Transfer::choose(&state).is_none());
        for tablet in state.tablets.values_mut() {
            tablet.primary = 1;
            tablet.secondary = Some(2);
        }
        let selected = Transfer::choose(&state).unwrap();
        let plan = selected.select(&state, &BTreeMap::new());
        assert_eq!(plan.node, 2, "prefer the full replica");
        let version = state.catalog_version;
        assert!(matches!(
            state.start_rebalance(version + 1, plan.clone()),
            CpResponse::Rejected(_)
        ));
        let mut wrong = plan.clone();
        wrong.node = 1;
        assert!(matches!(
            state.start_rebalance(version, wrong),
            CpResponse::Rejected(_)
        ));
        state
            .tablets
            .values_mut()
            .next()
            .unwrap()
            .secondary_caught_up = false;
        assert!(matches!(
            state.start_rebalance(version, plan.clone()),
            CpResponse::Rejected(_)
        ));
        state
            .tablets
            .values_mut()
            .next()
            .unwrap()
            .secondary_caught_up = true;
        let members = state.storage_nodes.clone();
        assert!(
            matches!(state.start_rebalance(version,plan.clone()),CpResponse::CatalogVersion(next) if next==version+1)
        );
        assert_eq!(members, state.storage_nodes);
        assert!(matches!(
            state.start_rebalance(version + 1, plan),
            CpResponse::Rejected(_)
        ));
    }

    #[test]
    fn recover_skewed_pairs_without_oscillation_or_same_node_replicas() {
        for nodes in 3..=6 {
            for count in [8, 16, 32, 64, 128] {
                for seed in 0..48_u64 {
                    let mut state = initial(nodes, count);
                    let mut rand = seed;
                    let mut next = || {
                        rand = rand.wrapping_mul(6364136223846793005).wrapping_add(1);
                        rand >> 32
                    };
                    let mut loads = BTreeMap::new();
                    for tablet in state.tablets.values_mut() {
                        let primary = 1 + next() % (1 + seed % nodes);
                        let backup = 1 + (primary + next() % (nodes - 1)) % nodes;
                        tablet.primary = primary;
                        tablet.secondary = Some(backup);
                        loads.insert(tablet.tablet_id, next() % 1000);
                    }
                    let mut seen = BTreeSet::new();
                    while let Some(step) = Transfer::choose(&state) {
                        assert!(seen.insert(
                            state
                                .tablets
                                .values()
                                .map(|t| (t.primary, t.secondary))
                                .collect::<Vec<_>>()
                        ));
                        let plan = step.select(&state, &loads);
                        assert!(matches!(
                            state.start_rebalance(state.catalog_version, plan.clone()),
                            CpResponse::CatalogVersion(_)
                        ));
                        // Model a completed, fully verified transfer. RPC, storage and
                        // lease revocation are exercised by the rolling restart probe.
                        for tablet in state.tablets.values_mut() {
                            if plan.primaries.contains(&tablet.tablet_id) {
                                tablet.secondary = Some(tablet.primary);
                                tablet.primary = plan.node;
                            } else if plan.secondaries.contains(&tablet.tablet_id) {
                                tablet.secondary = Some(plan.node);
                            }
                            assert_ne!(Some(tablet.primary), tablet.secondary);
                        }
                        assert!(matches!(
                            state.finish_expansion(plan.node),
                            CpResponse::CatalogVersion(_)
                        ));
                    }
                    for primary in [true, false] {
                        let counts = (1..=nodes)
                            .map(|node| {
                                state
                                    .tablets
                                    .values()
                                    .filter(|t| {
                                        if primary {
                                            t.primary == node
                                        } else {
                                            t.secondary == Some(node)
                                        }
                                    })
                                    .count()
                            })
                            .collect::<Vec<_>>();
                        assert!(
                            counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 1,
                            "{counts:?} for seed {seed}"
                        );
                    }
                }
            }
        }
    }
}

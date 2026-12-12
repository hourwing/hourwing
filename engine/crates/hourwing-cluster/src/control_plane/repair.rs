// SPDX-License-Identifier: Apache-2.0
//! Product RF=2 repair with interim WAL replicas
//! (`docs/design-proposals/interim-wal-replicas.md`, TLA+ `PacificAInterimReplica`).
//!
//! The leader plans every reconfiguration from heartbeats and announced departures, one Raft
//! entry per pass. Storage nodes install what the catalog names: the primary of a new epoch
//! first, then its secondary, which keeps the history it already holds and copies only what it
//! lacks. No step copies a whole tablet or stops writes to wait for a copy.

use super::*;

/// How long a missing node may stay away before its interim replacement copies the history it
/// lacks. A node that returns sooner copies only the writes it missed.
pub(crate) const DEFAULT_DEAD_NODE_DELAY_NS: u64 = 300_000_000_000;

/// A storage node announces that it is leaving or back. A leaving node first asks without
/// revoking anything and keeps serving until the leader is ready to move its tablets; then it
/// revokes its primary leases and lists them, which lets their secondaries take over at once.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct Departure {
    pub leaving: bool,
    /// `(scope_group, tablet, epoch)` of every primary lease the node revoked and will not renew.
    pub revoked: Vec<(u32, u64, u64)>,
}

/// The leader's answer to a [`Departure`]: whether it can reconfigure tablets right now, which
/// it cannot while a recently elected leader waits out its silence window, and whether any
/// tablet that still needs the node has somewhere to go. When none has, for example while the
/// whole cluster stops, the node leaves without waiting.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub(crate) struct DepartureReply {
    pub ready: bool,
    #[serde(default)]
    pub movable: bool,
}

/// A member reports that its local copy covers everything through `committed`.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct CoverageReport {
    pub group: u32,
    pub tablet: u64,
    pub epoch: u64,
    pub committed: u64,
}

/// A tablet the planner cannot move yet, and why; logged when the reason changes and at most
/// every [`STUCK_LOG_INTERVAL`] otherwise.
#[derive(Default)]
pub(crate) struct PlannerLog {
    stuck: BTreeMap<u64, (String, std::time::Instant)>,
}

const STUCK_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

impl PlannerLog {
    fn report(&mut self, stuck: Vec<(u64, String)>) {
        let now = std::time::Instant::now();
        let current: BTreeSet<u64> = stuck.iter().map(|(t, _)| *t).collect();
        self.stuck.retain(|t, _| current.contains(t));
        let mut lines: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for (tablet, reason) in stuck {
            let fresh = self.stuck.get(&tablet).is_none_or(|(last, at)| {
                *last != reason || now.duration_since(*at) >= STUCK_LOG_INTERVAL
            });
            if fresh {
                lines.entry(reason.clone()).or_default().push(tablet);
                self.stuck.insert(tablet, (reason, now));
            }
        }
        for (reason, tablets) in lines {
            eprintln!(
                "hourwing: cannot reconfigure tablets {}: {reason}",
                list(&tablets)
            );
        }
    }
}

/// At most 16 ids, then a count of the rest.
fn list(ids: &[u64]) -> String {
    let mut out: Vec<String> = ids.iter().take(16).map(u64::to_string).collect();
    if ids.len() > 16 {
        out.push(format!("and {} more", ids.len() - 16));
    }
    out.join(", ")
}

/// One line describing a planning pass's changes by kind.
fn summarize(catalog: &CpReplicatedCatalog, changes: &[CpFailover]) -> String {
    let mut kinds: BTreeMap<&'static str, Vec<u64>> = BTreeMap::new();
    for c in changes {
        if let Some(t) = catalog.tablets.get(&(c.scope_group, c.tablet_id)) {
            kinds.entry(describe(t, c)).or_default().push(c.tablet_id);
        }
    }
    let parts: Vec<String> = kinds
        .iter()
        .map(|(kind, tablets)| format!("{} {kind} (tablets {})", tablets.len(), list(tablets)))
        .collect();
    format!("{} tablets: {}", changes.len(), parts.join("; "))
}

/// What a reconfiguration does, for the log.
fn describe(t: &CpTabletRecord, c: &CpFailover) -> &'static str {
    if c.new_primary != t.primary {
        if c.new_secondary == Some(t.primary) {
            "handoffs"
        } else {
            "promotions"
        }
    } else if c.new_secondary == t.secondary {
        "epoch renewals"
    } else if c
        .new_secondary
        .and_then(|n| t.retained_donors.get(&n))
        .is_some_and(|d| d.holds_history())
    {
        "returns"
    } else {
        "interim replicas"
    }
}

/// What the catalog asks of one node for one tablet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Assignment {
    Primary,
    Secondary,
    /// Keep the local copy, read-only, until the active pair no longer needs it.
    Donor,
    /// No configuration needs a local copy.
    None,
}

#[derive(Clone, Debug)]
pub(crate) struct TabletAssignment {
    pub group: ScopeGroupId,
    pub tablet: TabletId,
    pub epoch: Epoch,
    pub assignment: Assignment,
    pub primary: NodeId,
    /// The catalog counts this member's copy as complete through the last reconfiguration.
    pub verified: bool,
    /// The member may copy missing history now. A primary always may; a secondary waits for
    /// the leader, which lets an absent node return first.
    pub backfill: bool,
    /// Nodes that can serve missing history, in order of preference.
    pub sources: Vec<NodeId>,
    /// Both members are verified through the committed sequence, so no former member's copy is
    /// needed any more.
    pub pair_covered: bool,
}

impl CpRetainedDonor {
    /// The donor holds every committed entry from the first sequence.
    pub fn holds_history(&self) -> bool {
        self.from_seq <= 1
    }
}

impl CpTabletRecord {
    /// What the leader may record about `node` when it leaves the active pair.
    fn departing_donor(&self, node: u64, watermark: u64, cut: u64) -> CpRetainedDonor {
        let full = if node == self.primary {
            self.primary_caught_up
        } else {
            self.secondary_caught_up
        };
        let from_seq = if full {
            1
        } else if node == self.primary {
            self.committed_seq.saturating_add(1)
        } else {
            self.secondary_backfill_cut_seq.saturating_add(1)
        };
        CpRetainedDonor {
            node_id: node,
            max_donatable_seq: watermark.max(self.committed_seq).min(cut),
            covered_time_bounds: self.covered_time_bounds,
            is_migration_source: false,
            from_seq,
        }
    }

    fn sources_for(&self, node: u64) -> Vec<NodeId> {
        let mut sources = Vec::new();
        let other = if node == self.primary {
            self.secondary
                .filter(|_| self.secondary_is_verified_through_committed())
        } else {
            Some(self.primary).filter(|_| self.primary_caught_up)
        };
        sources.extend(other.map(NodeId));
        let mut donors: Vec<&CpRetainedDonor> = self
            .retained_donors
            .values()
            .filter(|d| d.node_id != node)
            .collect();
        donors.sort_by_key(|d| (!d.holds_history(), std::cmp::Reverse(d.max_donatable_seq)));
        sources.extend(donors.into_iter().map(|d| NodeId(d.node_id)));
        if sources.is_empty() && node != self.primary {
            sources.push(NodeId(self.primary));
        }
        sources
    }
}

impl LeaderVolatileMemory {
    /// Storage nodes heard from within failure detection that have not announced a departure.
    fn up_nodes(
        &self,
        catalog: &CpReplicatedCatalog,
        now: MonoInstant,
        t_detect_ns: u64,
    ) -> BTreeSet<u64> {
        catalog
            .storage_nodes
            .keys()
            .copied()
            .filter(|&n| {
                !self.departing.contains(&NodeId(n))
                    && self
                        .heartbeat_seen_mono
                        .get(&NodeId(n))
                        .is_some_and(|seen| now.0.saturating_sub(seen.0) <= t_detect_ns)
            })
            .collect()
    }
}

impl CpReplicatedCatalog {
    /// Whether a tablet that still needs `node` can move to nodes in `up`, as the planner would
    /// move it: a full secondary that stays up takes over a primary, and a spare outside the pair
    /// replaces a secondary while the primary stays up.
    pub(crate) fn can_move_off(&self, node: u64, up: &BTreeSet<u64>) -> bool {
        self.tablets.values().any(|t| {
            if t.epoch != t.allocated_epoch || t.active_migration.is_some() {
                false
            } else if t.primary == node {
                t.secondary_caught_up && t.secondary.is_some_and(|s| up.contains(&s))
            } else if t.secondary == Some(node) {
                up.contains(&t.primary) && up.iter().any(|&n| n != t.primary && n != node)
            } else {
                false
            }
        })
    }

    /// Every tablet as seen by `node`, for the storage reconcile loop.
    pub(crate) fn assignments_for(&self, node: u64) -> Vec<TabletAssignment> {
        self.tablets
            .values()
            .map(|t| {
                let assignment = if t.primary == node {
                    Assignment::Primary
                } else if t.secondary == Some(node) {
                    Assignment::Secondary
                } else if t.retained_donors.contains_key(&node) {
                    Assignment::Donor
                } else {
                    Assignment::None
                };
                TabletAssignment {
                    group: ScopeGroupId(t.scope_group),
                    tablet: TabletId(t.tablet_id),
                    epoch: Epoch(t.epoch),
                    assignment,
                    primary: NodeId(t.primary),
                    verified: t.member_is_verified_through_committed(node) == Some(true),
                    backfill: assignment == Assignment::Primary || t.backfill_started,
                    sources: t.sources_for(node),
                    pair_covered: t.is_dual_covered(),
                }
            })
            .collect()
    }

    /// Plans at most one reconfiguration per tablet. `up` excludes departing nodes. Returns the
    /// changes and, for tablets that need one but cannot have it yet, the reason.
    fn plan_reconfigurations(
        &self,
        up: &BTreeSet<u64>,
        missing: &BTreeSet<u64>,
        departing: &BTreeSet<u64>,
        vol: &LeaderVolatileMemory,
        now: MonoInstant,
        timing: LeaseTimingConfig,
    ) -> (Vec<CpFailover>, Vec<(u64, String)>) {
        let absent = |n: u64| missing.contains(&n) || departing.contains(&n);
        let mut planned = Vec::new();
        let mut stuck = Vec::new();
        for t in self.tablets.values() {
            if t.epoch != t.allocated_epoch || t.active_migration.is_some() {
                continue;
            }
            let mut changes = Vec::new();
            let (sg, tid) = (ScopeGroupId(t.scope_group), TabletId(t.tablet_id));
            let wm = |n: u64| {
                vol.watermarks
                    .get(&(sg, tid, NodeId(n)))
                    .copied()
                    .unwrap_or(0)
            };
            let cut = t
                .committed_seq
                .max(wm(t.primary))
                .max(t.secondary.map_or(0, wm));
            // Live nodes outside the pair, nodes without a copy of this tablet first.
            let mut spares: Vec<u64> = self
                .storage_nodes
                .keys()
                .copied()
                .filter(|&n| n != t.primary && Some(n) != t.secondary && up.contains(&n))
                .collect();
            spares.sort_by_key(|n| t.retained_donors.contains_key(n));
            let spare = spares.first().copied();
            let installed = |n: u64| vol.installed.get(&(tid, NodeId(n))) == Some(&Epoch(t.epoch));
            let change = |new_primary: u64,
                          new_secondary: Option<u64>,
                          leaving: Option<u64>,
                          donor_node: u64| CpFailover {
                scope_group: t.scope_group,
                tablet_id: t.tablet_id,
                new_epoch: t.allocated_epoch + 1,
                new_primary,
                new_secondary,
                backfill_cut_seq: cut,
                backfill_time_range: None,
                donor_node: Some(donor_node),
                retain_old_donor: leaving.map(|n| t.departing_donor(n, wm(n), cut)),
            };
            let lease = vol
                .primary_leases
                .get(&tid)
                .filter(|le| le.holder == NodeId(t.primary) && le.epoch == Epoch(t.epoch));
            // A revoked lease never renews at its epoch, so its tablet always moves to a new one.
            let revoked = lease.is_some_and(|le| le.revoked_at_mono.is_some());
            if absent(t.primary) || revoked {
                let secondary = t.secondary.filter(|n| up.contains(n));
                let lease_over = revoked
                    || !lease.is_some_and(|le| {
                        now.0
                            < le.last_grant_mono
                                .0
                                .saturating_add(timing.planned_switch_lease_wait_ns())
                    });
                let promote = match secondary {
                    // Only a secondary that installed the epoch can take over.
                    Some(sec) if !installed(sec) => {
                        if missing.contains(&t.primary) && lease_over {
                            stuck.push((
                                t.tablet_id,
                                format!(
                                    "primary {} is missing and secondary {sec} has not installed epoch {}",
                                    t.primary, t.epoch
                                ),
                            ));
                        }
                        false
                    }
                    // TLA+ `PromoteSecondaryWith`: only once the last lease has run out.
                    Some(_) if missing.contains(&t.primary) => lease_over,
                    // TLA+ `PlannedPrimaryDepart`: a full secondary, after the revocation.
                    Some(_) => revoked && t.secondary_caught_up,
                    None => {
                        if missing.contains(&t.primary) {
                            stuck.push((
                                t.tablet_id,
                                format!("primary {} and its secondary are both away", t.primary),
                            ));
                        }
                        false
                    }
                };
                if let (true, Some(sec)) = (promote, secondary) {
                    let complete = t.secondary_is_verified_through_committed();
                    // A former primary that is up keeps serving as the secondary (TLA+
                    // `InstallHandoffSecondary`); otherwise an interim replica takes its place.
                    // A new primary that still lacks history pairs with no donor it may need:
                    // it copies from the donors first and gets a secondary once complete.
                    let (new_secondary, leaving) =
                        if up.contains(&t.primary) && t.primary_is_verified_through_committed() {
                            (Some(t.primary), None)
                        } else if complete {
                            (spare, Some(t.primary))
                        } else {
                            (
                                spare.filter(|n| !t.retained_donors.contains_key(n)),
                                Some(t.primary),
                            )
                        };
                    let source = if complete {
                        sec
                    } else {
                        t.retained_donors
                            .values()
                            .find(|d| d.holds_history())
                            .map_or(t.primary, |d| d.node_id)
                    };
                    changes.push(change(sec, new_secondary, leaving, source));
                } else if revoked && up.contains(&t.primary) {
                    // The node that revoked came back before its tablets moved: same primary,
                    // new epoch, and a replacement for the secondary if that one is away.
                    let keep = t.secondary.filter(|&n| !absent(n));
                    let (new_secondary, leaving) = match keep {
                        Some(sec) => (Some(sec), None),
                        None => (spare, t.secondary),
                    };
                    changes.push(change(t.primary, new_secondary, leaving, t.primary));
                }
            } else if t.secondary.is_none_or(absent) {
                // TLA+ `TabletReplaceFailedSecondary` / `PlannedReplaceSecondary`. The primary
                // must be installed and complete, or a donor it needs could become the member.
                let usable = spares.iter().copied().find(|n| {
                    t.primary_is_verified_through_committed() || !t.retained_donors.contains_key(n)
                });
                match usable {
                    Some(new_secondary) if installed(t.primary) => changes.push(change(
                        t.primary,
                        Some(new_secondary),
                        t.secondary,
                        t.primary,
                    )),
                    Some(_) => {}
                    None if spares.is_empty() => stuck.push((
                        t.tablet_id,
                        "no live node outside the pair can hold an interim replica".into(),
                    )),
                    // The incomplete primary first copies from its donors.
                    None => {}
                }
            } else if !t.secondary_caught_up
                && !t.backfill_started
                && t.primary_is_verified_through_committed()
            {
                // TLA+ `ReturnRetainedSecondary`: a donor with full history is back and
                // replaces the interim replica, which stays a donor until the pair is covered.
                // Only an interim replica that has not started copying is replaced. A returned
                // donor copies only what it missed and is never replaced in turn, so two donors
                // that both hold the whole history cannot take turns.
                let returning = t.retained_donors.values().find(|d| {
                    d.holds_history()
                        && !d.is_migration_source
                        && up.contains(&d.node_id)
                        && d.node_id != t.primary
                        && Some(d.node_id) != t.secondary
                });
                if let Some(d) = returning.filter(|_| installed(t.primary)) {
                    changes.push(change(t.primary, Some(d.node_id), t.secondary, t.primary));
                }
            }
            for change in changes {
                match t.validate_failover(&change) {
                    Ok(()) => planned.push(change),
                    Err(reason) => stuck.push((t.tablet_id, reason)),
                }
            }
        }
        (planned, stuck)
    }
}

impl socket::SocketControlPlane {
    /// One planning pass on the leader: reconfigure tablets with an absent or returning member,
    /// let interim replicas copy history after the dead-node delay, and retire donors that the
    /// active pair no longer needs.
    pub(crate) fn plan_tablet_repairs(&self) -> Result<(), ControlPlaneError> {
        let v = &self.voter;
        if !v.is_raft_leader() {
            return Ok(());
        }
        let mut planner_log = self.planning.lock();
        let now = v.clock.now();
        let (majority, term, silence) = v.refresh_quorum_contact(now);
        if !majority {
            return Ok(());
        }
        let timing = v.lease_timing;
        let (changes, backfills, retirements, membership, summary) = {
            let mut vol = v.volatile.lock();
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
                .saturating_sub(timing.leader_silence_duration_ns());
            let mut live = BTreeSet::new();
            let mut missing = BTreeSet::new();
            for &nid in catalog.storage_nodes.keys() {
                let seen = vol.heartbeat_seen_mono.get(&NodeId(nid));
                if now.0.saturating_sub(seen.map_or(elected, |s| s.0)) > timing.t_detect_ns {
                    missing.insert(nid);
                } else if seen.is_some() {
                    live.insert(nid);
                }
            }
            let departing: BTreeSet<u64> = vol.departing.iter().map(|n| n.0).collect();
            let up = vol.up_nodes(catalog, now, timing.t_detect_ns);
            // A missing primary's lease is not renewed while its tablets move. A departing node
            // keeps renewing until it revokes; a revoked lease never renews.
            vol.draining = catalog
                .tablets
                .values()
                .filter(|t| missing.contains(&t.primary))
                .map(|t| (TabletId(t.tablet_id), NodeId(t.primary)))
                .collect();
            // Epoch changes wait out the silence window; leases keep renewing meanwhile.
            let (changes, stuck) = if silence == 0 {
                catalog.plan_reconfigurations(&up, &missing, &departing, &vol, now, timing)
            } else {
                (Vec::new(), Vec::new())
            };
            planner_log.report(stuck);
            let summary = summarize(catalog, &changes);
            let mut backfills = Vec::new();
            let mut retirements = Vec::new();
            let mut interim = BTreeMap::new();
            for t in catalog.tablets.values() {
                let tid = TabletId(t.tablet_id);
                if t.secondary.is_some() && !t.secondary_caught_up && !t.backfill_started {
                    let since = match vol.interim_since.get(&tid) {
                        Some(&(epoch, at)) if epoch == t.epoch => at,
                        _ => now,
                    };
                    interim.insert(tid, (t.epoch, since));
                    if now.0.saturating_sub(since.0) >= self.dead_node_delay_ns {
                        backfills.push((t.scope_group, t.tablet_id, t.epoch));
                    }
                }
                if t.primary_is_verified_through_committed()
                    && t.secondary_is_verified_through_committed()
                {
                    for d in t.retained_donors.values() {
                        let required = t.committed_seq.max(d.max_donatable_seq);
                        if !d.is_migration_source
                            && t.primary_verified_seq.is_some_and(|s| s >= required)
                            && t.secondary_verified_seq.is_some_and(|s| s >= required)
                        {
                            retirements.push((t.scope_group, t.tablet_id, d.node_id));
                        }
                    }
                }
            }
            vol.interim_since = interim;
            let membership: Vec<_> = catalog
                .storage_nodes
                .iter()
                .filter_map(|(&id, &healthy)| {
                    ((healthy && missing.contains(&id)) || (!healthy && live.contains(&id)))
                        .then_some((id, !healthy))
                })
                .collect();
            (changes, backfills, retirements, membership, summary)
        };
        if !changes.is_empty() {
            eprintln!("hourwing: reconfiguring {summary}");
            let resp = v.propose(CpRequest::ReconfigureTablets(changes.clone()))?;
            if let CpResponse::Reconfigured { epochs, .. } = resp {
                let mut vol = v.volatile.lock();
                for (change, epoch) in changes.iter().zip(epochs) {
                    let Some(epoch) = epoch else { continue };
                    // The leader vouches for the new primary at once; storage still checks its
                    // own lease, which its first write or heartbeat requests.
                    vol.primary_leases.insert(
                        TabletId(change.tablet_id),
                        PrimaryLeaseEntry {
                            holder: NodeId(change.new_primary),
                            epoch: Epoch(epoch),
                            last_grant_mono: now,
                            revoked_at_mono: None,
                        },
                    );
                }
                vol.generation = vol.generation.wrapping_add(1);
            }
        }
        // Everything else in one entry: each committed entry wakes every storage node.
        let rest: Vec<CpRequest> = backfills
            .into_iter()
            .map(|(scope_group, tablet_id, epoch)| CpRequest::StartBackfill {
                scope_group,
                tablet_id,
                epoch,
            })
            .chain(
                retirements
                    .into_iter()
                    .map(
                        |(scope_group, tablet_id, donor_node)| CpRequest::RetireRetainedDonor {
                            scope_group,
                            tablet_id,
                            donor_node,
                        },
                    ),
            )
            .chain(
                membership
                    .into_iter()
                    .map(|(node_id, healthy)| CpRequest::SetNodeMembership { node_id, healthy }),
            )
            .collect();
        v.propose_all(rest)
    }

    /// The configuration this node must install, read under the store lock without cloning
    /// the tenant catalog.
    pub(crate) fn assignments(&self, node: NodeId) -> Vec<TabletAssignment> {
        self.voter
            .store
            .inner
            .read()
            .catalog
            .assignments_for(node.0)
    }

    /// Leader side of `DEPART`. A leaving node has already revoked the listed primary leases;
    /// recording the revocation lets its secondaries take over without waiting for the leases
    /// to run out.
    pub(crate) fn leader_departure(
        &self,
        from: NodeId,
        departure: &Departure,
    ) -> Result<DepartureReply, ControlPlaneError> {
        if !self.voter.is_raft_leader() {
            return Err(ControlPlaneError::NotLeader {
                leader_hint: self.voter.raft_metrics().current_leader.map(NodeId),
            });
        }
        let now = self.voter.clock.now();
        let (majority, _, silence) = self.voter.refresh_quorum_contact(now);
        {
            let mut vol = self.voter.volatile.lock();
            if departure.leaving {
                vol.departing.insert(from);
            } else {
                vol.departing.remove(&from);
            }
            for &(_, tablet, epoch) in &departure.revoked {
                let revoked = PrimaryLeaseEntry {
                    holder: from,
                    epoch: Epoch(epoch),
                    last_grant_mono: MonoInstant::ZERO,
                    revoked_at_mono: Some(now),
                };
                match vol.primary_leases.entry(TabletId(tablet)) {
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(revoked);
                    }
                    // A lease of a newer epoch, or another holder's, is not this node's to revoke.
                    std::collections::btree_map::Entry::Occupied(mut entry) => {
                        let le = entry.get_mut();
                        if le.epoch < Epoch(epoch) {
                            *le = PrimaryLeaseEntry {
                                last_grant_mono: le.last_grant_mono,
                                ..revoked
                            };
                        } else if le.epoch == Epoch(epoch) && le.holder == from {
                            le.revoked_at_mono.get_or_insert(now);
                        }
                    }
                }
            }
            vol.generation = vol.generation.wrapping_add(1);
        }
        if departure.leaving {
            self.plan_tablet_repairs()?;
        }
        let movable = {
            let vol = self.voter.volatile.lock();
            let state = self.voter.store.inner.read();
            let up = vol.up_nodes(&state.catalog, now, self.voter.lease_timing.t_detect_ns);
            state.catalog.can_move_off(from.0, &up)
        };
        Ok(DepartureReply {
            ready: majority && silence == 0,
            movable,
        })
    }

    /// On the leader, waits until the primary of every tablet whose primary is up has reported
    /// installing the current epoch, which means it holds a lease from this leader. A stopping
    /// leader hands off only then, so a primary it just placed never waits for an election to
    /// get its first lease; the successor renews it during its silence window.
    pub(crate) async fn await_primaries_installed(&self, timeout: std::time::Duration) {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline && !self.primaries_installed() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    fn primaries_installed(&self) -> bool {
        let v = &self.voter;
        if !v.is_raft_leader() {
            return true;
        }
        let now = v.clock.now();
        let vol = v.volatile.lock();
        let state = v.store.inner.read();
        let up = vol.up_nodes(&state.catalog, now, v.lease_timing.t_detect_ns);
        state.catalog.tablets.values().all(|t| {
            !up.contains(&t.primary)
                || vol
                    .installed
                    .get(&(TabletId(t.tablet_id), NodeId(t.primary)))
                    == Some(&Epoch(t.epoch))
        })
    }

    /// Whether the applied catalog names `node` the primary of `tablet` at `epoch`.
    pub(crate) fn names_primary(
        &self,
        group: ScopeGroupId,
        tablet: TabletId,
        epoch: Epoch,
        node: NodeId,
    ) -> bool {
        self.voter
            .store
            .inner
            .read()
            .catalog
            .tablets
            .get(&(group.0, tablet.0))
            .is_some_and(|t| t.epoch == epoch.0 && t.primary == node.0)
    }

    /// Leader side of `COVERAGE`: records, in one entry, that members' copies are complete
    /// through the last reconfiguration cut, which is what retiring donors and returning them
    /// require. A report about an older epoch, a member that left or a copy that does not reach
    /// the cut is skipped; the member reports again once it applies.
    pub(crate) fn leader_coverage(
        &self,
        from: NodeId,
        reports: &[CoverageReport],
    ) -> Result<(), ControlPlaneError> {
        let milestones: Vec<CpRequest> = {
            let state = self.voter.store.inner.read();
            reports
                .iter()
                .filter_map(|report| {
                    let t = state.catalog.tablets.get(&(report.group, report.tablet))?;
                    if t.epoch != report.epoch {
                        return None;
                    }
                    let required = if from.0 == t.primary {
                        (!t.primary_is_verified_through_committed()).then_some(t.committed_seq)?
                    } else if t.secondary == Some(from.0) {
                        (!t.secondary_is_verified_through_committed())
                            .then_some(t.committed_seq.max(t.secondary_backfill_cut_seq))?
                    } else {
                        return None;
                    };
                    (report.committed >= required).then(|| {
                        CpRequest::RecordCoverageMilestone(SerCoverageMilestone {
                            replica_node: Some(from.0),
                            scope_group: report.group,
                            tablet_id: report.tablet,
                            epoch: report.epoch,
                            committed_seq: required,
                            remaining_pending_time_ranges: Vec::new(),
                            fully_caught_up: true,
                        })
                    })
                })
                .collect()
        };
        self.voter.propose_all(milestones)
    }

    /// Sends `method` to the current leader, or handles it here when this node leads.
    pub(crate) fn call_leader<Q: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        method: u8,
        request: &Q,
        local: impl FnOnce() -> Result<R, ControlPlaneError>,
    ) -> Result<R, ControlPlaneError> {
        let leader = self.leader()?;
        let result = if leader == self.rpc.id {
            local()
        } else {
            self.rpc
                .call::<_, Result<R, ControlPlaneError>>(leader, method, request)
                .map_err(|e| ControlPlaneError::QuorumUnavailable(e.to_string()))?
        };
        self.invalidate_routing_cache();
        result
    }

    /// The version of the catalog this node has applied; it changes with every committed entry
    /// that changes placement, so storage nodes can react to it at once.
    pub(crate) fn applied_catalog_version(&self) -> u64 {
        self.voter.store.inner.read().catalog.catalog_version
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> CpReplicatedCatalog {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(3, 4).unwrap() {
            let mut spec = SerTabletSpec::from(&spec);
            spec.primary = 1;
            spec.secondary = Some(2);
            catalog.insert_tablet_spec(&spec).unwrap();
        }
        catalog.storage_nodes.insert(3, true);
        catalog
    }

    fn plan(
        catalog: &CpReplicatedCatalog,
        live: &[u64],
        departing: &[u64],
        vol: &LeaderVolatileMemory,
        now: u64,
    ) -> Vec<CpFailover> {
        let installed: Vec<(u64, u64)> = Vec::new();
        plan_installed(catalog, live, departing, vol, now, &installed)
    }

    /// Plans as [`plan`], with `vol` reporting each live member installed at the tablet's epoch
    /// unless listed in `not_installed` as `(tablet, node)`.
    fn plan_installed(
        catalog: &CpReplicatedCatalog,
        live: &[u64],
        departing: &[u64],
        vol: &LeaderVolatileMemory,
        now: u64,
        not_installed: &[(u64, u64)],
    ) -> Vec<CpFailover> {
        let mut vol = vol.clone();
        for t in catalog.tablets.values() {
            for node in [Some(t.primary), t.secondary].into_iter().flatten() {
                if !not_installed.contains(&(t.tablet_id, node)) {
                    vol.installed
                        .insert((TabletId(t.tablet_id), NodeId(node)), Epoch(t.epoch));
                }
            }
        }
        let vol = &vol;
        let live: BTreeSet<u64> = live.iter().copied().collect();
        let departing: BTreeSet<u64> = departing.iter().copied().collect();
        let missing = catalog
            .storage_nodes
            .keys()
            .copied()
            .filter(|n| !live.contains(n))
            .collect();
        let up = live.difference(&departing).copied().collect();
        let (changes, _stuck) = catalog.plan_reconfigurations(
            &up,
            &missing,
            &departing,
            vol,
            MonoInstant(now),
            LeaseTimingConfig::default(),
        );
        changes
    }

    fn apply(catalog: &mut CpReplicatedCatalog, changes: Vec<CpFailover>) -> Vec<Option<u64>> {
        match catalog.apply_request(CpRequest::ReconfigureTablets(changes)) {
            CpResponse::Reconfigured { epochs, .. } => epochs,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn absent_secondary_gets_an_interim_replica_and_stays_a_donor() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        assert_eq!(changes.len(), 4);
        assert!(changes
            .iter()
            .all(|c| c.new_primary == 1 && c.new_secondary == Some(3)));
        assert_eq!(apply(&mut catalog, changes), vec![Some(2); 4]);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.epoch, t.primary, t.secondary), (2, 1, Some(3)));
        assert!(!t.secondary_caught_up && !t.backfill_started);
        assert!(t.retained_donors[&2].holds_history());
        // The interim pair is stable while the donor stays away.
        assert!(plan(&catalog, &[1, 3], &[], &vol, 2).is_empty());
    }

    #[test]
    fn returning_donor_replaces_the_interim_replica_and_copies_at_once() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        // The primary committed five writes the catalog has not recorded yet.
        for tid in 1..=4 {
            vol.watermarks
                .insert((ScopeGroupId(0), TabletId(tid), NodeId(1)), 5);
        }
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        assert!(changes.iter().all(|c| c.backfill_cut_seq == 5));
        apply(&mut catalog, changes);
        // The primary has not reported coverage at the new cut yet: no return.
        assert!(plan(&catalog, &[1, 2, 3], &[], &vol, 2).is_empty());
        for t in catalog.tablets.values_mut() {
            t.primary_verified_seq = Some(t.committed_seq);
        }
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, 3);
        assert!(changes
            .iter()
            .all(|c| c.new_secondary == Some(2) && c.retain_old_donor.unwrap().node_id == 3));
        assert_eq!(apply(&mut catalog, changes), vec![Some(3); 4]);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.epoch, t.secondary), (3, Some(2)));
        assert!(
            t.backfill_started,
            "a returning donor copies only what it missed"
        );
        let interim = t.retained_donors[&3];
        assert!(
            !interim.holds_history(),
            "the interim replica held only the tail"
        );
    }

    #[test]
    fn crashed_primary_is_replaced_after_its_lease_and_departing_one_after_revocation() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        let granted = MonoInstant(1_000_000_000);
        for tid in 1..=4 {
            assert!(vol.renew_primary_lease(TabletId(tid), NodeId(1), Epoch(1), granted));
        }
        let wait = LeaseTimingConfig::default().planned_switch_lease_wait_ns();
        assert!(plan(&catalog, &[2, 3], &[], &vol, granted.0 + wait - 1).is_empty());
        let changes = plan(&catalog, &[2, 3], &[], &vol, granted.0 + wait);
        assert!(changes
            .iter()
            .all(|c| c.new_primary == 2 && c.new_secondary == Some(3)));

        // A departing primary needs the revocation acknowledgement, not the lease wait.
        assert!(plan(&catalog, &[1, 2, 3], &[1], &vol, granted.0 + 1).is_empty());
        for le in vol.primary_leases.values_mut() {
            le.revoked_at_mono = Some(granted);
        }
        let changes = plan(&catalog, &[1, 2, 3], &[1], &vol, granted.0 + 1);
        assert!(changes.iter().all(|c| c.new_primary == 2
            && c.new_secondary == Some(3)
            && c.retain_old_donor.unwrap().node_id == 1));
        apply(&mut catalog, changes);
        // Interim secondaries cannot take over from a departing primary.
        assert!(plan(&catalog, &[1, 2, 3], &[2], &vol, granted.0 + 2)
            .iter()
            .all(|c| c.new_primary != 3));
    }

    fn revoke_all(vol: &mut LeaderVolatileMemory, holder: u64, epoch: u64) {
        for tid in 1..=4 {
            vol.primary_leases.insert(
                TabletId(tid),
                PrimaryLeaseEntry {
                    holder: NodeId(holder),
                    epoch: Epoch(epoch),
                    last_grant_mono: MonoInstant(1),
                    revoked_at_mono: Some(MonoInstant(2)),
                },
            );
        }
    }

    #[test]
    fn revoked_primary_that_stays_up_hands_off_and_serves_as_the_secondary() {
        let mut catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        revoke_all(&mut vol, 1, 1);
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, 3);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_primary == 2
            && c.new_secondary == Some(1)
            && c.retain_old_donor.is_none()));
        apply(&mut catalog, changes);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.epoch, t.primary, t.secondary), (2, 2, Some(1)));
        assert!(
            t.backfill_started,
            "the former primary copies only what it missed"
        );
        assert!(t.retained_donors.is_empty());
    }

    #[test]
    fn revoked_primary_without_a_live_secondary_moves_to_a_new_epoch_with_a_replacement() {
        let catalog = catalog();
        let mut vol = LeaderVolatileMemory::new();
        revoke_all(&mut vol, 1, 1);
        let changes = plan(&catalog, &[1, 3], &[], &vol, 3);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_primary == 1
            && c.new_secondary == Some(3)
            && c.retain_old_donor.unwrap().node_id == 2));
    }

    #[test]
    fn only_a_secondary_that_installed_the_epoch_takes_over() {
        let catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        let lease_over = LeaseTimingConfig::default().planned_switch_lease_wait_ns() + 1;
        let not_installed: Vec<(u64, u64)> = (1..=4).map(|t| (t, 2)).collect();
        assert!(
            plan_installed(&catalog, &[2, 3], &[], &vol, lease_over, &not_installed).is_empty()
        );
        assert_eq!(plan(&catalog, &[2, 3], &[], &vol, lease_over).len(), 4);
    }

    #[test]
    fn incomplete_secondary_takes_over_alone_and_pairs_with_the_donor_once_complete() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        // Node 2 leaves: node 3 holds an interim replica, node 2 keeps its history.
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        apply(&mut catalog, changes);
        // Then the primary fails while node 2 is back but not yet the secondary again.
        let lease_over = LeaseTimingConfig::default().planned_switch_lease_wait_ns() + 1;
        let changes = plan(&catalog, &[2, 3], &[], &vol, lease_over);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_primary == 3
            && c.new_secondary.is_none()
            && c.retain_old_donor.unwrap().node_id == 1));
        assert_eq!(apply(&mut catalog, changes), vec![Some(3); 4]);
        let t = &catalog.tablets[&(0, 1)];
        assert_eq!((t.primary, t.secondary), (3, None));
        assert!(t.retained_donors[&1].holds_history() && t.retained_donors[&2].holds_history());
        let primary = catalog.assignments_for(3);
        let a = primary.iter().find(|a| a.tablet == TabletId(1)).unwrap();
        assert!(a.backfill && !a.verified);
        assert!(a.sources.contains(&NodeId(2)));
        // Not until the new primary holds the whole history does it take a donor as secondary.
        assert!(plan(&catalog, &[2, 3], &[], &vol, lease_over + 1).is_empty());
        for t in catalog.tablets.values_mut() {
            t.primary_caught_up = true;
            t.primary_verified_seq = Some(t.committed_seq);
        }
        let changes = plan(&catalog, &[2, 3], &[], &vol, lease_over + 2);
        assert!(changes
            .iter()
            .all(|c| c.new_primary == 3 && c.new_secondary == Some(2)));
        apply(&mut catalog, changes);
        let t = &catalog.tablets[&(0, 1)];
        assert!(t.backfill_started, "the donor copies only what it lacks");
    }

    #[test]
    fn a_returned_secondary_is_not_replaced_while_it_catches_up() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        // Node 2 leaves before any write, so the interim replica on node 3 holds the whole
        // (empty) history and is a full donor itself once node 2 takes its place back.
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        apply(&mut catalog, changes);
        let changes = plan(&catalog, &[1, 2, 3], &[], &vol, 2);
        assert_eq!(changes.len(), 4);
        assert!(changes.iter().all(|c| c.new_secondary == Some(2)));
        apply(&mut catalog, changes);
        let t = &catalog.tablets[&(0, 1)];
        assert!(t.retained_donors[&3].holds_history() && t.backfill_started);
        // Node 2 has not reported its coverage yet; node 3 must not take its place again.
        assert!(plan(&catalog, &[1, 2, 3], &[], &vol, 3).is_empty());
    }

    #[test]
    fn tablets_can_move_off_a_node_only_to_nodes_that_stay_up() {
        let catalog = catalog();
        let up = |nodes: &[u64]| nodes.iter().copied().collect::<BTreeSet<u64>>();
        // Node 1 is primary and node 2 secondary of every tablet.
        assert!(catalog.can_move_off(1, &up(&[2])));
        assert!(catalog.can_move_off(2, &up(&[1, 3])));
        assert!(
            !catalog.can_move_off(2, &up(&[1])),
            "no spare outside the pair"
        );
        assert!(
            !catalog.can_move_off(1, &up(&[3])),
            "the secondary is leaving too"
        );
        assert!(
            !catalog.can_move_off(3, &up(&[1, 2])),
            "node 3 holds nothing"
        );
    }

    #[test]
    fn assignments_name_roles_sources_and_when_to_copy() {
        let mut catalog = catalog();
        let vol = LeaderVolatileMemory::new();
        let changes = plan(&catalog, &[1, 3], &[], &vol, 1);
        apply(&mut catalog, changes);
        let interim = catalog.assignments_for(3);
        let a = interim.iter().find(|a| a.tablet == TabletId(1)).unwrap();
        assert_eq!(a.assignment, Assignment::Secondary);
        assert!(!a.backfill && !a.verified && !a.pair_covered);
        assert_eq!(a.sources.first(), Some(&NodeId(1)));
        let donor = catalog.assignments_for(2);
        assert!(donor.iter().all(|a| a.assignment == Assignment::Donor));
        let primary = catalog.assignments_for(1);
        assert!(primary
            .iter()
            .all(|a| a.assignment == Assignment::Primary && a.backfill));

        // After the dead-node delay the leader lets the interim replica copy history.
        let resp = catalog.apply_request(CpRequest::StartBackfill {
            scope_group: 0,
            tablet_id: 1,
            epoch: 2,
        });
        assert!(matches!(resp, CpResponse::CatalogVersion(_)), "{resp:?}");
        let a = catalog
            .assignments_for(3)
            .into_iter()
            .find(|a| a.tablet == TabletId(1))
            .unwrap();
        assert!(a.backfill);
        // A stale epoch is refused.
        let resp = catalog.apply_request(CpRequest::StartBackfill {
            scope_group: 0,
            tablet_id: 1,
            epoch: 1,
        });
        assert!(matches!(resp, CpResponse::Rejected(_)), "{resp:?}");
    }
}

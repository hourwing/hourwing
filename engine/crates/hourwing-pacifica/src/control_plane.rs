// SPDX-License-Identifier: Apache-2.0
//! Sans-IO Control-Plane Coordinator (`ControlPlaneMemberFsm` & `ControlPlaneCluster`),
//! modeling Raft check-quorum leader leases, deposed minority-leader residual renewals (H1),
//! bidirectional crystal-drift `ControlPlaneEpochGate` silence windows (D3 / DEF-6),
//! `T_detect` failure detection, M2 `NodeDown` vs confirmed `DiskLost` secondary faults,
//! `decide_rejoin_disposition` donor retention barriers (DEF-1 / H2), and 5-step D5 Learner migration.

use crate::protocol::{
    NodeHeartbeatRequest, NodeHeartbeatResponse, PacificAMessage, PrimaryPromotionSnapshot,
    ReplicaHeartbeatReport, TabletLeaseRenewal,
};
use hourwing_tablet_contract::{
    decide_rejoin_disposition, BackfillSourceState, Clock, ContractError, ControlPlaneEpochGate,
    CoverageManifest, CoverageMilestone, Epoch, ExportedRetryLedgerEntry, LeaseTimingConfig,
    LineageHistory, MonoInstant, NodeId, ReadWatermark, RejoinDisposition, Result, RevokeLeaseAck,
    ScopeGroupId, SeqRange, SlotId, SlotRange, TabletId, TabletRegistration, TabletRole, TabletSeq,
    TimeRange, WireEnvelope,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Default check-quorum ping cadence among control-plane Raft voters (`500 ms`).
pub const DEFAULT_CP_QUORUM_PING_INTERVAL_NS: u64 = 500_000_000;
/// Retransmission interval for unacknowledged control-plane transition commands (`300 ms`).
pub const DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS: u64 = 300_000_000;

/// Membership health state tracked by the control-plane Leader (D1, D3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeMembershipState {
    Up,
    Down,
}

/// Exact permanent data loss declaration emitted ONLY upon explicit operator disk-loss confirmation (M2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeclaredDataLoss {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub source_node: NodeId,
    pub lost_epoch: Epoch,
    pub lost_seq_ranges: Vec<SeqRange>,
    pub lost_time_ranges: Vec<TimeRange>,
}

/// Metadata for a `RetainedSource` donor replica held behind the dual-coverage GC barrier (D2.3, D5.5, DEF-1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedDonorRecord {
    pub node_id: NodeId,
    pub clamp_watermark: Option<ReadWatermark>,
    pub max_donatable_seq: TabletSeq,
    pub is_migration_source: bool,
}

/// Step-by-step phase of a 5-step whole-tablet Learner migration (D5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MigrationStep {
    /// Step 1: Enrolling target node as `TabletRole::Learner` in `epoch`.
    Step1AddLearner {
        command_id: u64,
        snapshot_cut_seq: TabletSeq,
        last_sent_at: MonoInstant,
    },
    /// Steps 2 & 3: Learner pulls snapshot `1..=snapshot_cut_seq` and streams WAL tail `(snapshot_cut_seq + 1)..`.
    Step2And3Catchup {
        snapshot_cut_seq: TabletSeq,
        revoke_command_id: Option<u64>,
        revoke_ack: Option<RevokeLeaseAck>,
        frozen_target_seq: Option<TabletSeq>,
        last_revoke_sent_at: Option<MonoInstant>,
    },
    /// Step 4: Planned lease revocation verified; executing atomic epoch cutover to `new_epoch`.
    Step4EpochCutover {
        new_epoch: Epoch,
        cutover_seq: TabletSeq,
        source_cmd_id: u64,
        source_acked: bool,
        companion_cmd_id: u64,
        companion_acked: bool,
        target_cmd_id: u64,
        target_acked: bool,
        last_sent_at: MonoInstant,
    },
    /// Step 5: Verifying dual-replica coverage on `(new_primary, new_secondary)` before dropping `source`.
    Step5DropRetainedSource {
        cutover_seq: TabletSeq,
        drop_cmd_id: Option<u64>,
        last_sent_at: Option<MonoInstant>,
    },
}

/// Active 5-step D5 Learner migration descriptor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveMigration {
    pub source_node: NodeId,
    pub target_node: NodeId,
    pub companion_node: NodeId,
    pub migrating_primary: bool,
    pub start_epoch: Epoch,
    pub step: MigrationStep,
}

#[derive(Clone, Debug)]
enum TabletTransition {
    FailoverPromoteSecondary {
        command_id: u64,
        old_primary: NodeId,
        new_primary: NodeId,
        new_epoch: Epoch,
        candidate_new_secondary: Option<NodeId>,
        last_sent_at: MonoInstant,
    },
    ReplaceFailedSecondary {
        command_id: u64,
        old_secondary: Option<NodeId>,
        new_secondary: NodeId,
        new_epoch: Epoch,
        last_sent_at: MonoInstant,
    },
    EnrollBackfillingSecondary {
        command_id: u64,
        target_node: NodeId,
        epoch: Epoch,
        backfill_cut_seq: TabletSeq,
        max_local_by_slot: BTreeMap<SlotId, u64>,
        portable_retry_ledger: Vec<ExportedRetryLedgerEntry>,
        historical_time_range: Option<TimeRange>,
        preferred_donor: NodeId,
        last_sent_at: MonoInstant,
    },
    Migration(ActiveMigration),
}

/// Authoritative Raft-backed metadata record for one tablet (D1).
#[derive(Clone, Debug)]
pub struct TabletControlState {
    pub scope_group: ScopeGroupId,
    pub tablet_id: TabletId,
    pub slot_range: SlotRange,
    pub epoch: Epoch,
    /// Highest epoch ever allocated in Raft state (`>= epoch`), preventing split-brain epoch reuse across CP failovers (`Inv1`).
    pub allocated_epoch: Epoch,
    pub primary: NodeId,
    pub secondary: Option<NodeId>,
    pub primary_caught_up: bool,
    pub secondary_caught_up: bool,
    pub committed_frontier: TabletSeq,
    pub pending_seq_gaps: Vec<SeqRange>,
    pub pending_time_gaps: Vec<TimeRange>,
    pub secondary_pending_seq_gaps: Vec<SeqRange>,
    pub secondary_pending_time_gaps: Vec<TimeRange>,
    pub historical_time_bounds: Option<TimeRange>,
    /// Cumulative `base_seq == 0` authoritative epoch-cut lineage (`cpEpochCutSeq` in M1-G2 TLA+).
    pub authoritative_lineage: LineageHistory,
    pub retained_donors: BTreeMap<NodeId, RetainedDonorRecord>,
    /// Nodes whose disks have not been confirmed destroyed and that previously held full historical coverage (M2 / DEF-1).
    pub historical_holders: BTreeSet<NodeId>,
    pub declared_losses: Vec<DeclaredDataLoss>,
    /// Set once operator explicitly confirms permanent loss of the last copy of unbackfilled history (M2).
    pub confirmed_permanent_loss: Option<(NodeId, Epoch)>,
    transition: Option<TabletTransition>,
}

impl TabletControlState {
    pub fn new_genesis(
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        primary: NodeId,
        secondary: Option<NodeId>,
    ) -> Self {
        let mut historical_holders = BTreeSet::new();
        historical_holders.insert(primary);
        if let Some(sec) = secondary {
            historical_holders.insert(sec);
        }
        Self {
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            allocated_epoch: epoch,
            primary,
            secondary,
            primary_caught_up: true,
            secondary_caught_up: secondary.is_some(),
            committed_frontier: TabletSeq::ZERO,
            pending_seq_gaps: Vec::new(),
            pending_time_gaps: Vec::new(),
            secondary_pending_seq_gaps: Vec::new(),
            secondary_pending_time_gaps: Vec::new(),
            historical_time_bounds: None,
            authoritative_lineage: LineageHistory::new(),
            retained_donors: BTreeMap::new(),
            historical_holders,
            declared_losses: Vec::new(),
            confirmed_permanent_loss: None,
            transition: None,
        }
    }

    pub fn active_migration(&self) -> Option<&ActiveMigration> {
        match &self.transition {
            Some(TabletTransition::Migration(m)) => Some(m),
            _ => None,
        }
    }

    pub fn has_in_flight_transition(&self) -> bool {
        self.transition.is_some()
    }

    pub fn is_transition_participant(&self, node: NodeId) -> bool {
        match &self.transition {
            Some(TabletTransition::FailoverPromoteSecondary {
                new_primary,
                candidate_new_secondary,
                ..
            }) => *new_primary == node || *candidate_new_secondary == Some(node),
            Some(TabletTransition::ReplaceFailedSecondary { new_secondary, .. }) => {
                *new_secondary == node
            }
            Some(TabletTransition::EnrollBackfillingSecondary { target_node, .. }) => {
                *target_node == node
            }
            Some(TabletTransition::Migration(m)) => {
                m.source_node == node || m.target_node == node || m.companion_node == node
            }
            None => false,
        }
    }
}

/// Shared low-frequency Raft log state replicated across CP majorities on leader failover (D1).
#[derive(Clone, Debug, Default)]
pub struct CpReplicatedState {
    pub cp_term: u64,
    pub commit_index: u64,
    pub tablets: BTreeMap<TabletId, TabletControlState>,
    pub disk_lost_confirmed: BTreeSet<NodeId>,
    pub failovers_completed: u64,
    pub secondary_replacements_completed: u64,
    pub migrations_completed: u64,
}

/// Frozen snapshot held by an isolated deposed CP Leader so it can still respond to heartbeats
/// from an isolated old primary until its local check-quorum lease expires (H1 / Mut1).
#[derive(Clone, Debug)]
struct DeposedLeaderState {
    deposed_term: u64,
    frozen_primaries: BTreeMap<TabletId, (Epoch, NodeId)>,
}

/// Role of one control-plane Raft voter node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CpVoterRole {
    Leader,
    Follower,
    /// Isolated old CP Leader unaware of newer `cp_term` until check-quorum expires or fenced.
    DeposedLeader,
}

/// Sans-IO Control-Plane Raft member running on one voter `NodeId`.
pub struct ControlPlaneMemberFsm<C: Clock> {
    node_id: NodeId,
    clock: Arc<C>,
    voters: Vec<NodeId>,
    storage_nodes: Vec<NodeId>,
    lease_timing: LeaseTimingConfig,
    role: CpVoterRole,
    current_term: u64,
    /// True iff this Leader currently has bidirectional connectivity to a live majority of `voters`
    /// required to append & commit Raft log mutations (`CpReplicatedState`, PAC-DEF-1).
    has_live_raft_quorum: bool,
    /// Active Raft state (authoritative when `role == CpVoterRole::Leader`).
    raft_state: CpReplicatedState,
    deposed: Option<DeposedLeaderState>,
    epoch_gate: ControlPlaneEpochGate,
    /// Per-voter `sent_at` of the latest acknowledged `CpQuorumPing` in `current_term` (or `deposed_term`).
    quorum_ack_sent_at: BTreeMap<NodeId, MonoInstant>,
    last_quorum_ping_at: Option<MonoInstant>,
    next_ping_seq: u64,
    next_command_id: u64,
    /// High-frequency Leader-memory-only heartbeat & lease tracking (never written to Raft log, D1).
    node_membership: BTreeMap<NodeId, NodeMembershipState>,
    last_heartbeat_at: BTreeMap<NodeId, MonoInstant>,
    last_lease_grant_at: BTreeMap<TabletId, MonoInstant>,
    latest_reports: BTreeMap<(NodeId, TabletId), ReplicaHeartbeatReport>,
    nodes_with_stale_tablet: BTreeMap<TabletId, BTreeSet<NodeId>>,
    rejoin_cmd_in_flight: BTreeMap<(NodeId, TabletId), (u64, MonoInstant)>,
    term_peer_notice_synced: BTreeSet<TabletId>,
}

impl<C: Clock> ControlPlaneMemberFsm<C> {
    pub fn new(
        node_id: NodeId,
        clock: Arc<C>,
        voters: Vec<NodeId>,
        storage_nodes: Vec<NodeId>,
        lease_timing: LeaseTimingConfig,
        initial_role: CpVoterRole,
        initial_state: CpReplicatedState,
    ) -> Result<Self> {
        lease_timing.validate()?;
        if voters.len() < 3 {
            return Err(ContractError::InvalidArgument(
                "control plane requires at least 3 Raft voters",
            ));
        }
        let now = clock.now();
        let epoch_gate = ControlPlaneEpochGate::new(now, lease_timing)?;
        let mut quorum_ack_sent_at = BTreeMap::new();
        if initial_role == CpVoterRole::Leader {
            for &v in &voters {
                quorum_ack_sent_at.insert(v, now);
            }
        }
        let mut node_membership = BTreeMap::new();
        let mut last_heartbeat_at = BTreeMap::new();
        for &n in &storage_nodes {
            node_membership.insert(n, NodeMembershipState::Up);
            last_heartbeat_at.insert(n, now);
        }

        let init_tids: BTreeSet<TabletId> = initial_state.tablets.keys().copied().collect();

        Ok(Self {
            node_id,
            clock,
            voters,
            storage_nodes,
            lease_timing,
            role: initial_role,
            current_term: initial_state.cp_term,
            has_live_raft_quorum: initial_role == CpVoterRole::Leader,
            raft_state: initial_state,
            deposed: None,
            epoch_gate,
            quorum_ack_sent_at,
            last_quorum_ping_at: None,
            next_ping_seq: 1,
            next_command_id: 1,
            node_membership,
            last_heartbeat_at,
            last_lease_grant_at: BTreeMap::new(),
            latest_reports: BTreeMap::new(),
            nodes_with_stale_tablet: BTreeMap::new(),
            rejoin_cmd_in_flight: BTreeMap::new(),
            term_peer_notice_synced: init_tids,
        })
    }

    /// Bootstraps a genesis Leader without requiring post-election silence at `t = 0` (cluster genesis).
    pub fn grant_genesis_silence_bypass(&mut self) -> Result<()> {
        // Only used at cluster genesis `Epoch(1)` before any prior leader ever existed.
        self.epoch_gate = ControlPlaneEpochGate::new(MonoInstant::ZERO, self.lease_timing)?;
        Ok(())
    }

    #[inline]
    pub const fn node_id(&self) -> NodeId {
        self.node_id
    }

    #[inline]
    pub const fn role(&self) -> CpVoterRole {
        self.role
    }

    #[inline]
    pub const fn current_term(&self) -> u64 {
        self.current_term
    }

    #[inline]
    pub const fn raft_state(&self) -> &CpReplicatedState {
        &self.raft_state
    }

    #[inline]
    pub fn epoch_gate(&self) -> &ControlPlaneEpochGate {
        &self.epoch_gate
    }

    pub fn node_membership(&self, node_id: NodeId) -> NodeMembershipState {
        self.node_membership
            .get(&node_id)
            .copied()
            .unwrap_or(NodeMembershipState::Down)
    }

    /// Evaluates whether this Leader (or isolated `DeposedLeader`) currently holds a valid
    /// check-quorum lease (`>= majority` voter acks within `t_election_timeout_ns` on local `Clock`, H1).
    pub fn leader_lease_valid(&self) -> bool {
        if !matches!(self.role, CpVoterRole::Leader | CpVoterRole::DeposedLeader) {
            return false;
        }
        let now = self.clock.now();
        let quorum = (self.voters.len() / 2) + 1;
        let fresh_voters = self
            .voters
            .iter()
            .filter(|&&v| {
                if v == self.node_id {
                    return true;
                }
                self.quorum_ack_sent_at.get(&v).is_some_and(|&sent_at| {
                    now.0.saturating_sub(sent_at.0) < self.lease_timing.t_election_timeout_ns
                })
            })
            .count();
        fresh_voters >= quorum
    }

    #[inline]
    pub const fn has_live_raft_quorum(&self) -> bool {
        self.has_live_raft_quorum
    }

    pub fn set_live_raft_quorum(&mut self, has_quorum: bool) {
        self.has_live_raft_quorum = has_quorum;
    }

    /// Returns `true` iff this voter is the authoritative `Leader`, holds a valid check-quorum lease,
    /// AND currently has live majority Raft connectivity required to commit `CpReplicatedState` entries (PAC-DEF-1).
    #[inline]
    pub fn can_commit_raft_mutation(&self) -> bool {
        self.role == CpVoterRole::Leader && self.leader_lease_valid() && self.has_live_raft_quorum
    }

    #[inline]
    fn bump_raft_commit(&mut self) {
        self.raft_state.commit_index = self.raft_state.commit_index.saturating_add(1);
    }

    /// Transitions this member to `DeposedLeader` when a majority elects another CP Leader while
    /// this node is partitioned away from the election quorum (H1).
    pub fn depose_into_minority(&mut self) {
        if self.role == CpVoterRole::Leader {
            let mut frozen_primaries = BTreeMap::new();
            for (&tid, t) in &self.raft_state.tablets {
                if t.allocated_epoch == t.epoch {
                    frozen_primaries.insert(tid, (t.epoch, t.primary));
                }
            }
            self.role = CpVoterRole::DeposedLeader;
            self.has_live_raft_quorum = false;
            self.deposed = Some(DeposedLeaderState {
                deposed_term: self.current_term,
                frozen_primaries,
            });
        }
    }

    /// Elects this voter as the new authoritative CP Raft Leader in `new_term`, installing
    /// `committed_raft_state` and starting the mandatory bidirectional-drift `ControlPlaneEpochGate`
    /// post-election silence window `ceil((T_election + T_lease) * (1 + ε) / (1 - ε))` (D3, H1, DEF-6).
    pub fn become_leader(
        &mut self,
        new_term: u64,
        mut committed_raft_state: CpReplicatedState,
        quorum_peers: &[NodeId],
    ) -> Result<()> {
        let quorum_needed = (self.voters.len() / 2) + 1;
        if quorum_peers.len() + 1 < quorum_needed {
            return Err(ContractError::ControlPlaneLeaderLeaseExpired);
        }
        let now = self.clock.now();
        committed_raft_state.cp_term = new_term;
        committed_raft_state.commit_index = committed_raft_state.commit_index.saturating_add(1);
        // Abort only pre-epoch-allocation migration steps (`Step1` / `Step2And3`); preserve and
        // immediately retry any committed epoch-advancing transition (`FailoverPromoteSecondary`,
        // `ReplaceFailedSecondary`, `EnrollBackfillingSecondary`, `Step4EpochCutover`, `Step5DropRetainedSource`)!
        for t in committed_raft_state.tablets.values_mut() {
            match &mut t.transition {
                Some(TabletTransition::Migration(ActiveMigration {
                    step:
                        MigrationStep::Step1AddLearner { .. } | MigrationStep::Step2And3Catchup { .. },
                    ..
                })) => {
                    t.transition = None;
                }
                Some(TabletTransition::FailoverPromoteSecondary { last_sent_at, .. })
                | Some(TabletTransition::ReplaceFailedSecondary { last_sent_at, .. })
                | Some(TabletTransition::EnrollBackfillingSecondary { last_sent_at, .. }) => {
                    *last_sent_at = MonoInstant::ZERO;
                }
                Some(TabletTransition::Migration(ActiveMigration {
                    step: MigrationStep::Step4EpochCutover { last_sent_at, .. },
                    ..
                })) => {
                    *last_sent_at = MonoInstant::ZERO;
                }
                Some(TabletTransition::Migration(ActiveMigration {
                    step: MigrationStep::Step5DropRetainedSource { last_sent_at, .. },
                    ..
                })) => {
                    *last_sent_at = None;
                }
                None => {}
            }
        }

        self.role = CpVoterRole::Leader;
        self.current_term = new_term;
        self.has_live_raft_quorum = true;
        self.raft_state = committed_raft_state;
        self.deposed = None;
        self.epoch_gate = ControlPlaneEpochGate::new(now, self.lease_timing)?;
        self.quorum_ack_sent_at.clear();
        self.quorum_ack_sent_at.insert(self.node_id, now);
        for &p in quorum_peers {
            self.quorum_ack_sent_at.insert(p, now);
        }
        self.last_heartbeat_at.clear();
        for &n in &self.storage_nodes {
            if self.raft_state.disk_lost_confirmed.contains(&n) {
                self.node_membership.insert(n, NodeMembershipState::Down);
            } else {
                self.node_membership.insert(n, NodeMembershipState::Up);
                self.last_heartbeat_at.insert(n, now);
            }
        }
        self.last_lease_grant_at.clear();
        self.rejoin_cmd_in_flight.clear();
        self.term_peer_notice_synced.clear();
        Ok(())
    }

    /// Updates a Follower's replicated Raft state snapshot.
    pub fn sync_follower_state(&mut self, state: CpReplicatedState) {
        if (state.cp_term, state.commit_index) >= (self.current_term, self.raft_state.commit_index)
            && self.role != CpVoterRole::Leader
        {
            self.current_term = state.cp_term;
            self.raft_state = state;
            self.role = CpVoterRole::Follower;
            self.has_live_raft_quorum = false;
            self.deposed = None;
        }
    }

    /// Simulates transient crash/reboot of this CP voter member (PAC-DEF-5):
    /// steps down `Leader` / `DeposedLeader` to `Follower` and wipes all D1 volatile leader tables,
    /// preserving only durable `current_term` and committed `raft_state`.
    pub fn on_node_crash_recover(&mut self) {
        self.role = CpVoterRole::Follower;
        self.deposed = None;
        self.has_live_raft_quorum = false;
        self.quorum_ack_sent_at.clear();
        self.last_quorum_ping_at = None;
        self.node_membership.clear();
        self.last_heartbeat_at.clear();
        self.last_lease_grant_at.clear();
        self.latest_reports.clear();
        self.nodes_with_stale_tablet.clear();
        self.rejoin_cmd_in_flight.clear();
        self.term_peer_notice_synced.clear();
    }

    /// Operator action confirming permanent disk destruction on `lost_node` (M2 / PAC-DEF-4).
    ///
    /// Declares `PermanentDataLoss` ONLY for unbackfilled historical intervals that have NO
    /// remaining intact copy across active replicas or `RetainedSource` donors!
    pub fn confirm_permanent_disk_loss(
        &mut self,
        lost_node: NodeId,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Vec<DeclaredDataLoss> {
        if !self.can_commit_raft_mutation() {
            return Vec::new();
        }
        self.raft_state.disk_lost_confirmed.insert(lost_node);
        self.node_membership
            .insert(lost_node, NodeMembershipState::Down);
        self.bump_raft_commit();

        let now = self.clock.now();
        let mut newly_declared = Vec::new();
        let tablet_ids: Vec<TabletId> = self.raft_state.tablets.keys().copied().collect();

        for &tid in &tablet_ids {
            let membership_map = &self.node_membership;
            let disk_lost_set = &self.raft_state.disk_lost_confirmed;
            let Some(t) = self.raft_state.tablets.get_mut(&tid) else {
                continue;
            };
            t.retained_donors.remove(&lost_node);
            t.historical_holders.remove(&lost_node);

            // Case 1: Active Primary itself has unbackfilled gaps and a donor disk was destroyed.
            // Case 2 (PAC-DEF-4): Active Primary `t.primary` ITSELF suffered permanent disk destruction
            // while surviving Secondary `t.secondary` is still `Backfilling` unbackfilled historical ranges!
            let sec_gaps_stranded = lost_node == t.primary
                && t.secondary.is_some()
                && !t.secondary_caught_up
                && !t.secondary_pending_seq_gaps.is_empty();

            if (!t.primary_caught_up && !t.pending_seq_gaps.is_empty()) || sec_gaps_stranded {
                if sec_gaps_stranded && t.pending_seq_gaps.is_empty() {
                    t.pending_seq_gaps = t.secondary_pending_seq_gaps.clone();
                    t.pending_time_gaps = if t.secondary_pending_time_gaps.is_empty() {
                        t.historical_time_bounds.into_iter().collect()
                    } else {
                        t.secondary_pending_time_gaps.clone()
                    };
                }

                let intact_retained = t
                    .retained_donors
                    .values()
                    .find(|d| {
                        !disk_lost_set.contains(&d.node_id)
                            && t.pending_seq_gaps
                                .iter()
                                .all(|g| d.max_donatable_seq >= g.end_inclusive)
                    })
                    .map(|d| d.node_id);

                // M2 / DEF-1: Also check if any un-destroyed offline/partitioned former holder
                // (`t.historical_holders` not in `disk_lost_confirmed`) still exists!
                let unconfirmed_offline_holder = t.historical_holders.iter().copied().find(|&h| {
                    !disk_lost_set.contains(&h)
                        && (h != t.primary || t.primary_caught_up)
                        && (Some(h) != t.secondary || t.secondary_caught_up)
                });

                let intact_donor = intact_retained.or(unconfirmed_offline_holder);

                if let Some(donor_id) = intact_donor {
                    let is_up = membership_map.get(&donor_id) == Some(&NodeMembershipState::Up)
                        && t.retained_donors.contains_key(&donor_id);
                    let st = if is_up {
                        BackfillSourceState::PeerHealthy {
                            source_node: donor_id,
                        }
                    } else {
                        BackfillSourceState::PeerTemporarilyOffline {
                            source_node: donor_id,
                        }
                    };
                    let pref = is_up.then_some(donor_id);
                    for target in [Some(t.primary), t.secondary].into_iter().flatten() {
                        if !disk_lost_set.contains(&target) {
                            outbox.push(WireEnvelope {
                                from: self.node_id,
                                to: target,
                                sent_at: now,
                                message: PacificAMessage::ControlUpdateBackfillSource {
                                    cp_term: self.current_term,
                                    tablet_id: tid,
                                    source_state: st,
                                    preferred_donor: pref,
                                },
                            });
                        }
                    }
                } else {
                    // All copies of `pending_seq_gaps` have suffered confirmed permanent disk loss (M2)!
                    let gap_end = t
                        .pending_seq_gaps
                        .last()
                        .map_or(TabletSeq::FIRST, |r| r.end_inclusive);
                    let lost_epoch =
                        t.authoritative_lineage
                            .epoch_of(gap_end)
                            .unwrap_or_else(|| {
                                if lost_node == t.primary {
                                    t.epoch
                                } else {
                                    Epoch(t.epoch.0.saturating_sub(1).max(1))
                                }
                            });
                    t.confirmed_permanent_loss = Some((lost_node, lost_epoch));
                    let loss = DeclaredDataLoss {
                        scope_group: t.scope_group,
                        tablet_id: tid,
                        source_node: lost_node,
                        lost_epoch,
                        lost_seq_ranges: t.pending_seq_gaps.clone(),
                        lost_time_ranges: if t.pending_time_gaps.is_empty() {
                            t.historical_time_bounds.into_iter().collect()
                        } else {
                            t.pending_time_gaps.clone()
                        },
                    };
                    if !t.declared_losses.contains(&loss) {
                        t.declared_losses.push(loss.clone());
                        newly_declared.push(loss);
                    }
                    let perm_state = BackfillSourceState::PermanentDataLossConfirmed {
                        source_node: lost_node,
                        lost_epoch,
                    };
                    for target in [Some(t.primary), t.secondary].into_iter().flatten() {
                        if !disk_lost_set.contains(&target) {
                            outbox.push(WireEnvelope {
                                from: self.node_id,
                                to: target,
                                sent_at: now,
                                message: PacificAMessage::ControlUpdateBackfillSource {
                                    cp_term: self.current_term,
                                    tablet_id: tid,
                                    source_state: perm_state,
                                    preferred_donor: None,
                                },
                            });
                        }
                    }
                }
            }
        }

        for tid in tablet_ids {
            self.drive_tablet_coordinator(tid, now, outbox);
        }
        newly_declared
    }

    /// Initiates a 5-step whole-tablet Learner migration from `source_node` to idle `target_node` (D5).
    pub fn start_migration(
        &mut self,
        tablet_id: TabletId,
        source_node: NodeId,
        target_node: NodeId,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) -> Result<()> {
        if !self.can_commit_raft_mutation() {
            return Err(ContractError::ControlPlaneLeaderLeaseExpired);
        }
        if self.node_membership(target_node) != NodeMembershipState::Up
            || self.raft_state.disk_lost_confirmed.contains(&target_node)
        {
            return Err(ContractError::InvalidArgument(
                "migration target_node must be Up with an intact disk",
            ));
        }

        let Some(t) = self.raft_state.tablets.get(&tablet_id) else {
            return Err(ContractError::UnknownTablet(tablet_id));
        };
        if t.transition.is_some() {
            return Err(ContractError::InvalidArgument(
                "tablet already has an in-flight control transition",
            ));
        }
        let Some(cur_sec) = t.secondary else {
            return Err(ContractError::InvalidArgument(
                "migration requires an active (Primary, Secondary) pair",
            ));
        };
        if source_node != t.primary && source_node != cur_sec {
            return Err(ContractError::InvalidArgument(
                "source_node must be active Primary or Secondary",
            ));
        }
        if target_node == t.primary
            || target_node == cur_sec
            || t.retained_donors.contains_key(&target_node)
            || self
                .nodes_with_stale_tablet
                .get(&tablet_id)
                .is_some_and(|s| s.contains(&target_node))
        {
            return Err(ContractError::InvalidArgument(
                "target_node already holds a replica of this tablet",
            ));
        }
        if !t.primary_caught_up || !t.secondary_caught_up {
            return Err(ContractError::InvalidArgument(
                "migration requires active replica pair to be caught up",
            ));
        }
        if self.node_membership(t.primary) != NodeMembershipState::Up
            || self.node_membership(cur_sec) != NodeMembershipState::Up
        {
            return Err(ContractError::InvalidArgument(
                "migration requires both Primary and Secondary to be Up",
            ));
        }

        let companion_node = if source_node == t.primary {
            cur_sec
        } else {
            t.primary
        };
        let migrating_primary = source_node == t.primary;
        let sec_caught_up = t.secondary_caught_up;
        let snap_cut = self
            .latest_reports
            .get(&(t.primary, tablet_id))
            .map_or(t.committed_frontier, |r| r.committed_seq);
        let scope_group = t.scope_group;
        let slot_range = t.slot_range;
        let epoch = t.epoch;
        let primary_node = t.primary;
        let cmd_id = self.alloc_command_id();
        let now = self.clock.now();

        let mut dummy_cov = CoverageManifest::new_full(scope_group, tablet_id, slot_range, epoch);
        dummy_cov.committed_seq = snap_cut;
        let reg = TabletRegistration::standard(
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            TabletRole::Learner,
            dummy_cov,
        );

        if let Some(t_mut) = self.raft_state.tablets.get_mut(&tablet_id) {
            t_mut.transition = Some(TabletTransition::Migration(ActiveMigration {
                source_node,
                target_node,
                companion_node,
                migrating_primary,
                start_epoch: epoch,
                step: MigrationStep::Step1AddLearner {
                    command_id: cmd_id,
                    snapshot_cut_seq: snap_cut,
                    last_sent_at: now,
                },
            }));
        }
        self.bump_raft_commit();

        // Immediately notify Primary in Step 1 to retain WAL tail frames `> snap_cut` for `target_node`.
        outbox.push(WireEnvelope {
            from: self.node_id,
            to: primary_node,
            sent_at: now,
            message: PacificAMessage::ControlAttachPeerNotice {
                cp_term: self.current_term,
                tablet_id,
                epoch,
                secondary: Some(cur_sec),
                secondary_is_backfilling: !sec_caught_up,
                learner: Some(target_node),
                learner_snapshot_cut: Some(snap_cut),
            },
        });

        outbox.push(WireEnvelope {
            from: self.node_id,
            to: target_node,
            sent_at: now,
            message: PacificAMessage::ControlEnrollReplicaReq {
                command_id: cmd_id,
                cp_term: self.current_term,
                registration: reg,
                portable_retry_ledger: Vec::new(),
                primary_node,
                preferred_donor: Some(primary_node),
                initial_source_state: None,
            },
        });
        Ok(())
    }

    fn alloc_command_id(&mut self) -> u64 {
        let local = self.next_command_id;
        self.next_command_id = self.next_command_id.saturating_add(1);
        (self.current_term << 32) | (local & 0xFFFF_FFFF)
    }

    /// Periodic sans-IO timer tick: sends check-quorum pings, detects `T_detect` node failures,
    /// drives failover/migration state machines, and sweeps `RetainedSource` donors once dual-covered.
    pub fn tick(&mut self, outbox: &mut Vec<WireEnvelope<PacificAMessage>>) {
        let now = self.clock.now();

        if matches!(self.role, CpVoterRole::Leader | CpVoterRole::DeposedLeader) {
            let should_ping = self.last_quorum_ping_at.is_none_or(|last| {
                now.0.saturating_sub(last.0) >= DEFAULT_CP_QUORUM_PING_INTERVAL_NS
            });
            if should_ping {
                self.emit_quorum_ping(now, outbox);
            }
        }

        if !self.can_commit_raft_mutation() {
            return;
        }

        // 1. Detect storage node outages via `T_detect` on Leader's monotonic clock (D3).
        let mut newly_down = Vec::new();
        for &n in &self.storage_nodes {
            if self.raft_state.disk_lost_confirmed.contains(&n) {
                self.node_membership.insert(n, NodeMembershipState::Down);
                continue;
            }
            if self.node_membership.get(&n) == Some(&NodeMembershipState::Up) {
                if let Some(&last_seen) = self.last_heartbeat_at.get(&n) {
                    if now.0.saturating_sub(last_seen.0) >= self.lease_timing.t_detect_ns {
                        self.node_membership.insert(n, NodeMembershipState::Down);
                        newly_down.push(n);
                    }
                }
            }
        }
        for n in newly_down {
            self.on_node_detected_down(n, now, outbox);
        }

        // 2. Drive per-tablet failover, secondary replacement, migration, and donor GC.
        let tablet_ids: Vec<TabletId> = self.raft_state.tablets.keys().copied().collect();
        for tid in tablet_ids {
            self.drive_tablet_coordinator(tid, now, outbox);
        }
    }

    fn emit_quorum_ping(
        &mut self,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let term = match self.role {
            CpVoterRole::Leader => self.current_term,
            CpVoterRole::DeposedLeader => self
                .deposed
                .as_ref()
                .map_or(self.current_term, |d| d.deposed_term),
            CpVoterRole::Follower => return,
        };
        let ping_seq = self.next_ping_seq;
        self.next_ping_seq = self.next_ping_seq.saturating_add(1);
        self.last_quorum_ping_at = Some(now);
        self.quorum_ack_sent_at.insert(self.node_id, now);

        for &peer in &self.voters {
            if peer == self.node_id {
                continue;
            }
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: peer,
                sent_at: now,
                message: PacificAMessage::CpQuorumPing {
                    cp_term: term,
                    ping_seq,
                    sent_at: now,
                },
            });
        }
    }

    fn on_node_detected_down(
        &mut self,
        down_node: NodeId,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let tablet_ids: Vec<TabletId> = self.raft_state.tablets.keys().copied().collect();
        for tid in tablet_ids {
            let Some(t) = self.raft_state.tablets.get(&tid) else {
                continue;
            };
            // M2: If a RetainedSource donor goes temporarily Down while active replicas are still
            // backfilling from it, preserve its identity & disk and push `PeerTemporarilyOffline`!
            if t.retained_donors.contains_key(&down_node)
                && (!t.primary_caught_up || !t.secondary_caught_up)
            {
                let alt_donor = self.pick_healthy_donor_for_tablet(tid);
                let (state, pref) = match alt_donor {
                    Some(alt) => (
                        BackfillSourceState::PeerHealthy { source_node: alt },
                        Some(alt),
                    ),
                    None => (
                        BackfillSourceState::PeerTemporarilyOffline {
                            source_node: down_node,
                        },
                        None,
                    ),
                };
                for member in [Some(t.primary), t.secondary].into_iter().flatten() {
                    if self.node_membership(member) == NodeMembershipState::Up {
                        outbox.push(WireEnvelope {
                            from: self.node_id,
                            to: member,
                            sent_at: now,
                            message: PacificAMessage::ControlUpdateBackfillSource {
                                cp_term: self.current_term,
                                tablet_id: tid,
                                source_state: state,
                                preferred_donor: pref,
                            },
                        });
                    }
                }
            }
        }
    }

    /// Handles one inbound message addressed to this control-plane voter.
    pub fn handle_message(
        &mut self,
        envelope: WireEnvelope<PacificAMessage>,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let sender = envelope.from;
        let now = self.clock.now();

        match envelope.message {
            PacificAMessage::CpQuorumPing {
                cp_term,
                ping_seq,
                sent_at,
            } => {
                if cp_term > self.current_term
                    || (cp_term == self.current_term && self.role == CpVoterRole::DeposedLeader)
                {
                    self.current_term = cp_term;
                    self.role = CpVoterRole::Follower;
                    self.deposed = None;
                }
                if cp_term >= self.current_term {
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: sender,
                        sent_at: now,
                        message: PacificAMessage::CpQuorumAck {
                            cp_term,
                            ping_seq,
                            sent_at,
                        },
                    });
                }
            }
            PacificAMessage::CpQuorumAck {
                cp_term,
                ping_seq: _,
                sent_at,
            } => match self.role {
                CpVoterRole::Leader if cp_term == self.current_term => {
                    let e = self.quorum_ack_sent_at.entry(sender).or_insert(sent_at);
                    if sent_at > *e {
                        *e = sent_at;
                    }
                }
                CpVoterRole::DeposedLeader => {
                    if let Some(dep) = &self.deposed {
                        if cp_term == dep.deposed_term {
                            let e = self.quorum_ack_sent_at.entry(sender).or_insert(sent_at);
                            if sent_at > *e {
                                *e = sent_at;
                            }
                        }
                    }
                }
                _ => {}
            },
            PacificAMessage::NodeHeartbeatReq(req) => {
                self.handle_node_heartbeat(sender, req, now, outbox);
            }
            PacificAMessage::CoverageMilestoneMsg(ms) => {
                if self.can_commit_raft_mutation() {
                    self.handle_coverage_milestone(sender, ms, now, outbox);
                }
            }
            PacificAMessage::ControlPromotePrimaryResp {
                command_id,
                tablet_id,
                new_epoch,
                result,
            } => {
                if self.can_commit_raft_mutation() {
                    self.handle_promote_primary_resp(
                        sender, command_id, tablet_id, new_epoch, result, now, outbox,
                    );
                }
            }
            PacificAMessage::ControlReconfigureIncumbentResp {
                command_id,
                tablet_id,
                new_epoch,
                result,
            } => {
                if self.can_commit_raft_mutation() {
                    self.handle_reconfigure_incumbent_resp(
                        sender, command_id, tablet_id, new_epoch, result, now, outbox,
                    );
                }
            }
            PacificAMessage::ControlEnrollReplicaResp {
                command_id,
                tablet_id,
                epoch,
                result,
            } => {
                if self.can_commit_raft_mutation() {
                    self.handle_enroll_replica_resp(
                        sender, command_id, tablet_id, epoch, result, now, outbox,
                    );
                }
            }
            PacificAMessage::ControlPromoteLearnerResp {
                command_id,
                tablet_id,
                final_epoch,
                result,
            } => {
                if self.can_commit_raft_mutation() {
                    self.handle_promote_learner_resp(
                        sender,
                        command_id,
                        tablet_id,
                        final_epoch,
                        result,
                        now,
                        outbox,
                    );
                }
            }
            PacificAMessage::ControlRevokeLeaseResp {
                command_id,
                ack,
                frozen_durable_seq,
                frozen_committed_seq,
            } => {
                if self.can_commit_raft_mutation() {
                    self.handle_revoke_lease_resp(
                        sender,
                        command_id,
                        ack,
                        frozen_durable_seq,
                        frozen_committed_seq,
                        now,
                        outbox,
                    );
                }
            }
            PacificAMessage::ControlRejoinDispositionResp {
                command_id,
                tablet_id,
                result,
            } => {
                if self.can_commit_raft_mutation() {
                    self.handle_rejoin_disposition_resp(
                        sender, command_id, tablet_id, result, now, outbox,
                    );
                }
            }
            PacificAMessage::ControlDropReplicaResp {
                command_id,
                tablet_id,
                result,
            } => {
                if self.can_commit_raft_mutation() {
                    self.handle_drop_replica_resp(sender, command_id, tablet_id, result);
                }
            }
            _ => {}
        }
    }

    fn handle_node_heartbeat(
        &mut self,
        sender: NodeId,
        req: NodeHeartbeatRequest,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        // H1: Isolated DeposedLeader continues responding while its residual check-quorum lease holds!
        if self.role == CpVoterRole::DeposedLeader {
            let lease_ok = self.leader_lease_valid();
            let Some(dep) = &self.deposed else {
                return;
            };
            let mut renewals = Vec::new();
            if lease_ok {
                for rep in &req.tablets {
                    if let Some(&(frozen_ep, frozen_p)) = dep.frozen_primaries.get(&rep.tablet_id) {
                        if sender == frozen_p
                            && rep.role == TabletRole::Primary
                            && rep.installed_epoch == frozen_ep
                        {
                            renewals.push(TabletLeaseRenewal {
                                tablet_id: rep.tablet_id,
                                epoch: frozen_ep,
                                heartbeat_sent_at: req.sent_at,
                                cp_leader_lease_valid: true,
                            });
                        }
                    }
                }
            }
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: sender,
                sent_at: now,
                message: PacificAMessage::NodeHeartbeatResp(NodeHeartbeatResponse {
                    heartbeat_seq: req.heartbeat_seq,
                    cp_term: dep.deposed_term,
                    cp_leader_lease_valid: lease_ok,
                    renewals,
                }),
            });
            return;
        }

        if self.role != CpVoterRole::Leader {
            return;
        }
        if self.raft_state.disk_lost_confirmed.contains(&sender) {
            return;
        }

        let was_down = self.node_membership(sender) == NodeMembershipState::Down;
        self.node_membership.insert(sender, NodeMembershipState::Up);
        self.last_heartbeat_at.insert(sender, now);

        let reported_tids: BTreeSet<TabletId> = req.tablets.iter().map(|r| r.tablet_id).collect();
        // Clear stale-tablet flags for any tablet no longer present on `sender` (e.g., after wipe/drop).
        for (&tid, stale_set) in &mut self.nodes_with_stale_tablet {
            if !reported_tids.contains(&tid) {
                stale_set.remove(&sender);
                self.rejoin_cmd_in_flight.remove(&(sender, tid));
            }
        }

        let lease_valid = self.leader_lease_valid();
        let can_commit = self.can_commit_raft_mutation();
        let mut raft_mutated = false;
        let mut renewals = Vec::new();

        for rep in req.tablets {
            let tid = rep.tablet_id;
            self.latest_reports.insert((sender, tid), rep.clone());

            let Some(t) = self.raft_state.tablets.get_mut(&tid) else {
                continue;
            };

            let is_active_primary = sender == t.primary && rep.installed_epoch == t.epoch;
            let is_active_secondary = t.secondary == Some(sender) && rep.installed_epoch == t.epoch;
            let is_active_learner = t
                .active_migration()
                .is_some_and(|m| m.target_node == sender && rep.role == TabletRole::Learner);

            if is_active_primary && rep.role == TabletRole::Primary {
                // PAC-DEF-1: Mutate `CpReplicatedState` ONLY when `can_commit` holds; pure D1
                // in-memory lease renewal for the already-committed `t.epoch` is gated by `lease_valid`.
                if can_commit {
                    t.primary_caught_up = rep.fully_caught_up;
                    if rep.committed_seq > t.committed_frontier {
                        t.committed_frontier = rep.committed_seq;
                    }
                    if !rep.fully_caught_up {
                        t.pending_seq_gaps = rep.pending_seq_ranges.clone();
                        t.pending_time_gaps = rep.pending_time_ranges.clone();
                    } else {
                        t.pending_seq_gaps.clear();
                        t.pending_time_gaps.clear();
                        t.historical_holders.insert(sender);
                    }
                    Self::merge_time_bounds(
                        &mut t.historical_time_bounds,
                        &rep.covered_time_ranges,
                    );
                    let _ = Self::extend_authoritative_lineage(
                        &mut t.authoritative_lineage,
                        &rep.lineage,
                        rep.committed_seq,
                    );
                    raft_mutated = true;
                }

                // Never renew a Primary read lease once a higher `allocated_epoch` has been minted
                // (e.g., `FailoverPromoteSecondary` in flight) or planned migration is revoking it (`Inv10`)!
                let epoch_superseded = rep.installed_epoch < t.allocated_epoch;
                let being_replaced_by_failover = matches!(
                    &t.transition,
                    Some(TabletTransition::FailoverPromoteSecondary { old_primary, .. })
                        if *old_primary == sender
                );
                let revoking_primary = matches!(
                    &t.transition,
                    Some(TabletTransition::Migration(ActiveMigration {
                        migrating_primary: true,
                        source_node,
                        step: MigrationStep::Step2And3Catchup {
                            revoke_command_id: Some(_),
                            ..
                        } | MigrationStep::Step4EpochCutover { .. },
                        ..
                    })) if *source_node == sender
                );

                if lease_valid && !epoch_superseded && !revoking_primary {
                    self.last_lease_grant_at.insert(tid, now);
                    renewals.push(TabletLeaseRenewal {
                        tablet_id: tid,
                        epoch: t.epoch,
                        heartbeat_sent_at: req.sent_at,
                        cp_leader_lease_valid: true,
                    });
                } else if can_commit
                    && being_replaced_by_failover
                    && rep.fenced_epoch < t.allocated_epoch
                {
                    let fence_ep = t.allocated_epoch;
                    let local_cmd = self.next_command_id;
                    self.next_command_id = self.next_command_id.saturating_add(1);
                    let fence_cmd_id = (self.current_term << 32) | (local_cmd & 0xFFFF_FFFF);
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: sender,
                        sent_at: now,
                        message: PacificAMessage::ControlFenceReq {
                            command_id: fence_cmd_id,
                            cp_term: self.current_term,
                            tablet_id: tid,
                            min_epoch: fence_ep,
                        },
                    });
                }
                if can_commit
                    && t.active_migration().is_none()
                    && (self.term_peer_notice_synced.insert(tid) || req.heartbeat_seq == 1)
                {
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: sender,
                        sent_at: now,
                        message: PacificAMessage::ControlAttachPeerNotice {
                            cp_term: self.current_term,
                            tablet_id: tid,
                            epoch: t.epoch,
                            secondary: t.secondary,
                            secondary_is_backfilling: !t.secondary_caught_up,
                            learner: None,
                            learner_snapshot_cut: None,
                        },
                    });
                }
            } else if is_active_secondary && rep.role == TabletRole::Secondary {
                if can_commit {
                    t.secondary_caught_up = rep.fully_caught_up;
                    if !rep.fully_caught_up {
                        t.secondary_pending_seq_gaps = rep.pending_seq_ranges.clone();
                        t.secondary_pending_time_gaps = rep.pending_time_ranges.clone();
                    } else {
                        t.secondary_pending_seq_gaps.clear();
                        t.secondary_pending_time_gaps.clear();
                        t.historical_holders.insert(sender);
                    }
                    if rep.committed_seq > t.committed_frontier {
                        t.committed_frontier = rep.committed_seq;
                    }
                    raft_mutated = true;
                }
            } else if !is_active_learner && !t.is_transition_participant(sender) {
                // Stale or retained replica on `sender`: mark & reconcile via `decide_rejoin_disposition`!
                self.nodes_with_stale_tablet
                    .entry(tid)
                    .or_default()
                    .insert(sender);
            }
        }

        if raft_mutated {
            self.bump_raft_commit();
        }

        outbox.push(WireEnvelope {
            from: self.node_id,
            to: sender,
            sent_at: now,
            message: PacificAMessage::NodeHeartbeatResp(NodeHeartbeatResponse {
                heartbeat_seq: req.heartbeat_seq,
                cp_term: self.current_term,
                cp_leader_lease_valid: lease_valid,
                renewals,
            }),
        });

        if can_commit {
            let tablet_ids: Vec<TabletId> = self.raft_state.tablets.keys().copied().collect();
            for tid in tablet_ids {
                if was_down {
                    self.notify_recovered_donor_if_needed(tid, sender, now, outbox);
                }
                self.drive_tablet_coordinator(tid, now, outbox);
            }
        }
    }

    fn merge_time_bounds(bounds: &mut Option<TimeRange>, covered: &[TimeRange]) {
        for r in covered {
            *bounds = match *bounds {
                None => Some(*r),
                Some(cur) => {
                    TimeRange::inclusive(cur.min_ts.min(r.min_ts), cur.max_ts.max(r.max_ts)).ok()
                }
            };
        }
    }

    /// Extends CP's cumulative `base_seq == 0` `authoritative_lineage` up to `up_to_seq`
    /// using `replica_lineage` (safe even when `replica_lineage.base_seq > 0` on a `Backfilling` node!).
    fn extend_authoritative_lineage(
        auth: &mut LineageHistory,
        replica_lineage: &LineageHistory,
        up_to_seq: TabletSeq,
    ) -> Result<()> {
        let cur_end = auth.durable_seq();
        if up_to_seq <= cur_end {
            return Ok(());
        }
        for seq_raw in (cur_end.0 + 1)..=up_to_seq.0 {
            let seq = TabletSeq(seq_raw);
            if let Some(ep) = replica_lineage.epoch_of(seq) {
                auth.record_seq(ep, seq)?;
            } else {
                break;
            }
        }
        Ok(())
    }

    fn active_pair_dual_covered(&self, tid: TabletId) -> bool {
        let Some(t) = self.raft_state.tablets.get(&tid) else {
            return false;
        };
        let Some(sec) = t.secondary else {
            return false;
        };
        if self.raft_state.disk_lost_confirmed.contains(&t.primary)
            || self.raft_state.disk_lost_confirmed.contains(&sec)
        {
            return false;
        }
        if !t.primary_caught_up || !t.secondary_caught_up {
            return false;
        }
        let p_ok = self.latest_reports.get(&(t.primary, tid)).is_some_and(|r| {
            r.installed_epoch == t.epoch
                && r.role == TabletRole::Primary
                && r.fully_caught_up
                && r.committed_seq >= t.committed_frontier
        });
        let s_ok = self.latest_reports.get(&(sec, tid)).is_some_and(|r| {
            r.installed_epoch == t.epoch
                && r.role == TabletRole::Secondary
                && r.fully_caught_up
                && r.committed_seq >= t.committed_frontier
        });
        p_ok && s_ok
    }

    /// Returns `true` when safe to wipe/retire a non-active replica:
    /// either `active_pair_dual_covered`, OR `secondary.is_none()` while `primary` is fully covered
    /// and the single-disk-loss budget is already spent (so wiping `n` lets `n` re-enroll to restore RF=2).
    fn safe_to_reclaim_stale_replica(&self, tid: TabletId) -> bool {
        if self.active_pair_dual_covered(tid) {
            return true;
        }
        let Some(t) = self.raft_state.tablets.get(&tid) else {
            return false;
        };
        t.secondary.is_none()
            && !self.raft_state.disk_lost_confirmed.is_empty()
            && self.node_membership(t.primary) == NodeMembershipState::Up
            && t.primary_caught_up
    }

    fn pick_healthy_donor_for_tablet(&self, tid: TabletId) -> Option<NodeId> {
        let t = self.raft_state.tablets.get(&tid)?;
        if t.primary_caught_up
            && self.node_membership(t.primary) == NodeMembershipState::Up
            && !self.raft_state.disk_lost_confirmed.contains(&t.primary)
        {
            return Some(t.primary);
        }
        t.retained_donors
            .values()
            .find(|d| {
                self.node_membership(d.node_id) == NodeMembershipState::Up
                    && !self.raft_state.disk_lost_confirmed.contains(&d.node_id)
                    && d.max_donatable_seq > TabletSeq::ZERO
            })
            .map(|d| d.node_id)
    }

    fn notify_recovered_donor_if_needed(
        &mut self,
        tid: TabletId,
        recovered_node: NodeId,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Some(t) = self.raft_state.tablets.get(&tid) else {
            return;
        };
        if (!t.primary_caught_up || !t.secondary_caught_up)
            && t.retained_donors.contains_key(&recovered_node)
        {
            for member in [Some(t.primary), t.secondary].into_iter().flatten() {
                if member != recovered_node
                    && self.node_membership(member) == NodeMembershipState::Up
                {
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: member,
                        sent_at: now,
                        message: PacificAMessage::ControlUpdateBackfillSource {
                            cp_term: self.current_term,
                            tablet_id: tid,
                            source_state: BackfillSourceState::PeerHealthy {
                                source_node: recovered_node,
                            },
                            preferred_donor: Some(recovered_node),
                        },
                    });
                }
            }
        }
    }

    fn reconcile_stale_replicas_for_tablet(
        &mut self,
        tid: TabletId,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let dual_covered = self.safe_to_reclaim_stale_replica(tid);
        let Some(t) = self.raft_state.tablets.get(&tid) else {
            return;
        };
        let cur_epoch = t.epoch;
        let auth_lineage = t.authoritative_lineage.clone();
        let active_p = t.primary;
        let active_s = t.secondary;
        let migration_src = match &t.transition {
            Some(TabletTransition::Migration(m)) => Some(m.source_node),
            _ => None,
        };

        let stale_nodes: Vec<NodeId> = self
            .nodes_with_stale_tablet
            .get(&tid)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default();

        for node in stale_nodes {
            if node == active_p || Some(node) == active_s || Some(node) == migration_src {
                continue;
            }
            if self
                .raft_state
                .tablets
                .get(&tid)
                .is_some_and(|t_chk| t_chk.is_transition_participant(node))
            {
                continue;
            }
            if self.node_membership(node) != NodeMembershipState::Up
                || self.raft_state.disk_lost_confirmed.contains(&node)
            {
                continue;
            }
            let Some(rep) = self.latest_reports.get(&(node, tid)).cloned() else {
                continue;
            };

            // Throttle duplicate in-flight rejoin commands unless retry interval elapsed.
            if let Some(&(_, last_at)) = self.rejoin_cmd_in_flight.get(&(node, tid)) {
                if now.0.saturating_sub(last_at.0) < DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS {
                    continue;
                }
            }

            // If already a RetainedSource and still not dual_covered, keep it retained untouched!
            if rep.role == TabletRole::RetainedSource
                && rep.fenced_epoch >= cur_epoch
                && !dual_covered
            {
                continue;
            }

            let disposition = decide_rejoin_disposition(&rep.lineage, &auth_lineage, dual_covered);
            match disposition {
                RejoinDisposition::RetainClampedPrefixDonor {
                    clamp_watermark, ..
                } => {
                    if clamp_watermark.epoch.is_nonzero()
                        && clamp_watermark.committed_seq > TabletSeq::ZERO
                    {
                        if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                            t_mut.retained_donors.insert(
                                node,
                                RetainedDonorRecord {
                                    node_id: node,
                                    clamp_watermark: Some(clamp_watermark),
                                    max_donatable_seq: clamp_watermark.committed_seq,
                                    is_migration_source: false,
                                },
                            );
                        }
                    }
                }
                RejoinDisposition::RetainAsReadOnlyDonor { catchup_from_seq } => {
                    let max_seq = TabletSeq(catchup_from_seq.0.saturating_sub(1));
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        t_mut.retained_donors.insert(
                            node,
                            RetainedDonorRecord {
                                node_id: node,
                                clamp_watermark: None,
                                max_donatable_seq: max_seq,
                                is_migration_source: false,
                            },
                        );
                    }
                }
                RejoinDisposition::WipeAndRebuildAsLearner { .. }
                | RejoinDisposition::SafeToRetireOrCatchUp { .. } => {}
            }

            let cmd_id = self.alloc_command_id();
            self.rejoin_cmd_in_flight.insert((node, tid), (cmd_id, now));
            self.bump_raft_commit();
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: node,
                sent_at: now,
                message: PacificAMessage::ControlRejoinDispositionReq {
                    command_id: cmd_id,
                    cp_term: self.current_term,
                    tablet_id: tid,
                    min_epoch: cur_epoch,
                    max_target_epoch: rep.installed_epoch,
                    disposition,
                },
            });
        }
    }

    fn handle_coverage_milestone(
        &mut self,
        sender: NodeId,
        ms: CoverageMilestone,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let tid = ms.tablet_id;
        if let Some(t) = self.raft_state.tablets.get_mut(&tid) {
            if ms.committed_seq > t.committed_frontier {
                t.committed_frontier = ms.committed_seq;
            }
            if sender == t.primary && ms.epoch == t.epoch && ms.fully_caught_up {
                t.primary_caught_up = true;
                t.pending_seq_gaps.clear();
                t.pending_time_gaps.clear();
                t.historical_holders.insert(sender);
            }
            if t.secondary == Some(sender) && ms.epoch == t.epoch && ms.fully_caught_up {
                t.secondary_caught_up = true;
                t.secondary_pending_seq_gaps.clear();
                t.secondary_pending_time_gaps.clear();
                t.historical_holders.insert(sender);
                // Inform Primary that Secondary is now fully caught up (no longer needs M1 old defs).
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: t.primary,
                    sent_at: now,
                    message: PacificAMessage::ControlAttachPeerNotice {
                        cp_term: self.current_term,
                        tablet_id: tid,
                        epoch: t.epoch,
                        secondary: Some(sender),
                        secondary_is_backfilling: false,
                        learner: t.active_migration().map(|m| m.target_node),
                        learner_snapshot_cut: None,
                    },
                });
            }
        }
        self.bump_raft_commit();
        if let Some(rep) = self.latest_reports.get_mut(&(sender, tid)) {
            if ms.committed_seq > rep.committed_seq {
                rep.committed_seq = ms.committed_seq;
            }
            if ms.committed_seq > rep.durable_seq {
                rep.durable_seq = ms.committed_seq;
            }
            if ms.fully_caught_up {
                rep.fully_caught_up = true;
                rep.pending_seq_ranges.clear();
                rep.pending_time_ranges.clear();
            }
        }
        self.reconcile_stale_replicas_for_tablet(tid, now, outbox);
        self.drive_tablet_coordinator(tid, now, outbox);
    }

    fn select_idle_candidate(&self, tid: TabletId, exclude: &[NodeId]) -> Option<NodeId> {
        let t = self.raft_state.tablets.get(&tid)?;
        for &cand in &self.storage_nodes {
            if exclude.contains(&cand)
                || cand == t.primary
                || Some(cand) == t.secondary
                || t.retained_donors.contains_key(&cand)
            {
                continue;
            }
            if self.node_membership(cand) != NodeMembershipState::Up
                || self.raft_state.disk_lost_confirmed.contains(&cand)
            {
                continue;
            }
            if self
                .nodes_with_stale_tablet
                .get(&tid)
                .is_some_and(|s| s.contains(&cand))
            {
                continue;
            }
            return Some(cand);
        }
        None
    }

    fn drive_tablet_coordinator(
        &mut self,
        tid: TabletId,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        self.reconcile_stale_replicas_for_tablet(tid, now, outbox);

        if self
            .raft_state
            .tablets
            .get(&tid)
            .is_some_and(|t| t.transition.is_some())
        {
            self.step_in_flight_transition(tid, now, outbox);
            return;
        }

        let Some(t) = self.raft_state.tablets.get(&tid) else {
            return;
        };
        let p_up = self.node_membership(t.primary) == NodeMembershipState::Up
            && !self.raft_state.disk_lost_confirmed.contains(&t.primary);
        let s_up = t.secondary.is_some_and(|s| {
            self.node_membership(s) == NodeMembershipState::Up
                && !self.raft_state.disk_lost_confirmed.contains(&s)
        });

        // Case 1: Primary failed (`!p_up`) while Secondary is alive (`s_up`) -> Promote Secondary!
        if !p_up && s_up {
            let Some(surviving_sec) = t.secondary else {
                return;
            };
            let old_primary = t.primary;
            let alloc_base = t.allocated_epoch.max(t.epoch);
            let last_grant = self.last_lease_grant_at.get(&tid).copied();
            let Ok(new_epoch) = self.epoch_gate.authorize_epoch_advance(
                tid,
                alloc_base,
                self.leader_lease_valid(),
                last_grant,
                None,
                self.clock.as_ref(),
            ) else {
                return;
            };

            let cand_new_s = self.select_idle_candidate(tid, &[old_primary, surviving_sec]);
            let cmd_id = self.alloc_command_id();
            let fence_cmd_id = self.alloc_command_id();

            if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                t_mut.allocated_epoch = new_epoch;
                t_mut.transition = Some(TabletTransition::FailoverPromoteSecondary {
                    command_id: cmd_id,
                    old_primary,
                    new_primary: surviving_sec,
                    new_epoch,
                    candidate_new_secondary: cand_new_s,
                    last_sent_at: now,
                });
            }
            self.bump_raft_commit();

            // Fence old primary (best-effort if partitioned; storage fence + lease expiry guarantees safety)
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: old_primary,
                sent_at: now,
                message: PacificAMessage::ControlFenceReq {
                    command_id: fence_cmd_id,
                    cp_term: self.current_term,
                    tablet_id: tid,
                    min_epoch: new_epoch,
                },
            });
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: surviving_sec,
                sent_at: now,
                message: PacificAMessage::ControlPromotePrimaryReq {
                    command_id: cmd_id,
                    cp_term: self.current_term,
                    tablet_id: tid,
                    new_epoch,
                    secondary: cand_new_s,
                    secondary_is_backfilling: true,
                },
            });
            return;
        }

        // Case 2: Primary is healthy (`p_up`), Secondary is missing or Down (`!s_up`) -> Replace Secondary!
        if p_up && !s_up {
            let primary = t.primary;
            let old_sec = t.secondary;
            let mut exclude = vec![primary];
            if let Some(os) = old_sec {
                exclude.push(os);
            }
            let Some(new_sec) = self.select_idle_candidate(tid, &exclude) else {
                return;
            };
            let alloc_base = t.allocated_epoch.max(t.epoch);
            let Ok(new_epoch) = self.epoch_gate.authorize_epoch_advance(
                tid,
                alloc_base,
                self.leader_lease_valid(),
                None,
                None,
                self.clock.as_ref(),
            ) else {
                return;
            };

            let cmd_id = self.alloc_command_id();
            if let Some(os) = old_sec {
                let fence_id = self.alloc_command_id();
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: os,
                    sent_at: now,
                    message: PacificAMessage::ControlFenceReq {
                        command_id: fence_id,
                        cp_term: self.current_term,
                        tablet_id: tid,
                        min_epoch: new_epoch,
                    },
                });
            }

            if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                t_mut.allocated_epoch = new_epoch;
                t_mut.transition = Some(TabletTransition::ReplaceFailedSecondary {
                    command_id: cmd_id,
                    old_secondary: old_sec,
                    new_secondary: new_sec,
                    new_epoch,
                    last_sent_at: now,
                });
            }
            self.bump_raft_commit();

            outbox.push(WireEnvelope {
                from: self.node_id,
                to: primary,
                sent_at: now,
                message: PacificAMessage::ControlReconfigureIncumbentReq {
                    command_id: cmd_id,
                    cp_term: self.current_term,
                    tablet_id: tid,
                    new_epoch,
                    expected_role: TabletRole::Primary,
                    peer: Some(new_sec),
                    peer_is_backfilling: true,
                    learner: None,
                },
            });
        }
    }

    fn step_in_flight_transition(
        &mut self,
        tid: TabletId,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Some(t) = self.raft_state.tablets.get(&tid).cloned() else {
            return;
        };
        let Some(tr) = t.transition else {
            return;
        };

        match tr {
            TabletTransition::FailoverPromoteSecondary {
                command_id,
                old_primary: _,
                new_primary,
                new_epoch,
                candidate_new_secondary,
                last_sent_at,
            } => {
                if self.node_membership(new_primary) != NodeMembershipState::Up {
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        t_mut.transition = None;
                    }
                    return;
                }
                if now.0.saturating_sub(last_sent_at.0) >= DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS {
                    if let Some(TabletTransition::FailoverPromoteSecondary {
                        last_sent_at: ts,
                        ..
                    }) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        *ts = now;
                    }
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: new_primary,
                        sent_at: now,
                        message: PacificAMessage::ControlPromotePrimaryReq {
                            command_id,
                            cp_term: self.current_term,
                            tablet_id: tid,
                            new_epoch,
                            secondary: candidate_new_secondary,
                            secondary_is_backfilling: true,
                        },
                    });
                }
            }
            TabletTransition::ReplaceFailedSecondary {
                command_id,
                old_secondary: _,
                new_secondary,
                new_epoch,
                last_sent_at,
            } => {
                if self.node_membership(t.primary) != NodeMembershipState::Up
                    || self.node_membership(new_secondary) != NodeMembershipState::Up
                {
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        t_mut.transition = None;
                    }
                    return;
                }
                if now.0.saturating_sub(last_sent_at.0) >= DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS {
                    if let Some(TabletTransition::ReplaceFailedSecondary {
                        last_sent_at: ts, ..
                    }) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        *ts = now;
                    }
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: t.primary,
                        sent_at: now,
                        message: PacificAMessage::ControlReconfigureIncumbentReq {
                            command_id,
                            cp_term: self.current_term,
                            tablet_id: tid,
                            new_epoch,
                            expected_role: TabletRole::Primary,
                            peer: Some(new_secondary),
                            peer_is_backfilling: true,
                            learner: None,
                        },
                    });
                }
            }
            TabletTransition::EnrollBackfillingSecondary {
                command_id,
                target_node,
                epoch,
                backfill_cut_seq,
                max_local_by_slot,
                portable_retry_ledger,
                historical_time_range,
                preferred_donor,
                last_sent_at,
            } => {
                if self.node_membership(target_node) != NodeMembershipState::Up {
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        t_mut.secondary = None;
                        t_mut.transition = None;
                    }
                    return;
                }
                if now.0.saturating_sub(last_sent_at.0) >= DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS {
                    if let Some(TabletTransition::EnrollBackfillingSecondary {
                        last_sent_at: ts,
                        ..
                    }) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        *ts = now;
                    }
                    if let Ok(reg) = Self::build_backfilling_registration(
                        t.scope_group,
                        tid,
                        t.slot_range,
                        epoch,
                        backfill_cut_seq,
                        max_local_by_slot,
                        historical_time_range,
                        preferred_donor,
                    ) {
                        let init_src_state =
                            if !t.primary_caught_up && backfill_cut_seq > TabletSeq::ZERO {
                                t.confirmed_permanent_loss.map(|(source_node, lost_epoch)| {
                                    BackfillSourceState::PermanentDataLossConfirmed {
                                        source_node,
                                        lost_epoch,
                                    }
                                })
                            } else {
                                None
                            };
                        outbox.push(WireEnvelope {
                            from: self.node_id,
                            to: target_node,
                            sent_at: now,
                            message: PacificAMessage::ControlEnrollReplicaReq {
                                command_id,
                                cp_term: self.current_term,
                                registration: reg,
                                portable_retry_ledger,
                                primary_node: t.primary,
                                preferred_donor: Some(preferred_donor),
                                initial_source_state: init_src_state,
                            },
                        });
                    }
                }
            }
            TabletTransition::Migration(mig) => {
                self.step_migration(tid, mig, now, outbox);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_backfilling_registration(
        scope_group: ScopeGroupId,
        tablet_id: TabletId,
        slot_range: SlotRange,
        epoch: Epoch,
        backfill_cut_seq: TabletSeq,
        max_local_by_slot: BTreeMap<SlotId, u64>,
        historical_time_range: Option<TimeRange>,
        source_node: NodeId,
    ) -> Result<TabletRegistration> {
        let cov = if backfill_cut_seq == TabletSeq::ZERO {
            CoverageManifest::new_full(scope_group, tablet_id, slot_range, epoch)
        } else {
            CoverageManifest::new_enrolling_with_backfill(
                scope_group,
                tablet_id,
                slot_range,
                epoch,
                backfill_cut_seq,
                historical_time_range,
                source_node,
            )?
        };
        Ok(TabletRegistration::backfilling_secondary(
            scope_group,
            tablet_id,
            slot_range,
            epoch,
            backfill_cut_seq,
            max_local_by_slot,
            cov,
        ))
    }

    fn step_migration(
        &mut self,
        tid: TabletId,
        mig: ActiveMigration,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Some(t) = self.raft_state.tablets.get(&tid).cloned() else {
            return;
        };

        // Pre-cutover crash check (`MigrationAbortPreSwitch` in TLA+):
        if matches!(
            mig.step,
            MigrationStep::Step1AddLearner { .. } | MigrationStep::Step2And3Catchup { .. }
        ) {
            let p_up = self.node_membership(t.primary) == NodeMembershipState::Up;
            let comp_up = self.node_membership(mig.companion_node) == NodeMembershipState::Up;
            let tgt_up = self.node_membership(mig.target_node) == NodeMembershipState::Up;
            if !p_up || !comp_up || !tgt_up {
                let drop_id = self.alloc_command_id();
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: mig.target_node,
                    sent_at: now,
                    message: PacificAMessage::ControlDropReplicaReq {
                        command_id: drop_id,
                        cp_term: self.current_term,
                        tablet_id: tid,
                        max_target_epoch: mig.start_epoch,
                    },
                });
                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: t.primary,
                    sent_at: now,
                    message: PacificAMessage::ControlAttachPeerNotice {
                        cp_term: self.current_term,
                        tablet_id: tid,
                        epoch: t.epoch,
                        secondary: t.secondary,
                        secondary_is_backfilling: !t.secondary_caught_up,
                        learner: None,
                        learner_snapshot_cut: None,
                    },
                });
                if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                    t_mut.transition = None;
                }
                self.bump_raft_commit();
                return;
            }
        }

        match mig.step {
            MigrationStep::Step1AddLearner {
                command_id,
                snapshot_cut_seq,
                last_sent_at,
            } => {
                if now.0.saturating_sub(last_sent_at.0) >= DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS {
                    let mut dummy_cov = CoverageManifest::new_full(
                        t.scope_group,
                        tid,
                        t.slot_range,
                        mig.start_epoch,
                    );
                    dummy_cov.committed_seq = snapshot_cut_seq;
                    let reg = TabletRegistration::standard(
                        t.scope_group,
                        tid,
                        t.slot_range,
                        mig.start_epoch,
                        TabletRole::Learner,
                        dummy_cov,
                    );
                    if let Some(TabletTransition::Migration(m_mut)) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        m_mut.step = MigrationStep::Step1AddLearner {
                            command_id,
                            snapshot_cut_seq,
                            last_sent_at: now,
                        };
                    }
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: mig.target_node,
                        sent_at: now,
                        message: PacificAMessage::ControlEnrollReplicaReq {
                            command_id,
                            cp_term: self.current_term,
                            registration: reg,
                            portable_retry_ledger: Vec::new(),
                            primary_node: t.primary,
                            preferred_donor: Some(t.primary),
                            initial_source_state: None,
                        },
                    });
                }
            }
            MigrationStep::Step2And3Catchup {
                snapshot_cut_seq,
                mut revoke_command_id,
                revoke_ack,
                frozen_target_seq,
                mut last_revoke_sent_at,
            } => {
                let Some(p_rep) = self.latest_reports.get(&(t.primary, tid)).cloned() else {
                    return;
                };
                let Some(l_rep) = self.latest_reports.get(&(mig.target_node, tid)).cloned() else {
                    return;
                };
                if l_rep.role != TabletRole::Learner || !l_rep.fully_caught_up {
                    return;
                }
                if l_rep.durable_seq < snapshot_cut_seq {
                    return;
                }

                // Once Learner is within 2 frames of Primary, pause new writes on `t.primary`
                // (and revoke its read lease if `mig.migrating_primary`) to establish an exact,
                // lossless `frozen_target_seq` before launching Step 4 cutover!
                if l_rep.durable_seq.0 + 2 >= p_rep.durable_seq.0 {
                    let need_send_revoke = frozen_target_seq.is_none()
                        && last_revoke_sent_at.is_none_or(|last| {
                            now.0.saturating_sub(last.0) >= DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS
                        });
                    if need_send_revoke {
                        let r_id = revoke_command_id.unwrap_or_else(|| self.alloc_command_id());
                        revoke_command_id = Some(r_id);
                        last_revoke_sent_at = Some(now);
                        outbox.push(WireEnvelope {
                            from: self.node_id,
                            to: t.primary,
                            sent_at: now,
                            message: PacificAMessage::ControlRevokeLeaseReq {
                                command_id: r_id,
                                cp_term: self.current_term,
                                tablet_id: tid,
                                target_epoch: t.epoch,
                                revoke_read_lease: mig.migrating_primary,
                            },
                        });
                    }
                }

                let synced = frozen_target_seq.is_some_and(|frozen_seq| {
                    p_rep.durable_seq == frozen_seq
                        && p_rep.committed_seq == frozen_seq
                        && l_rep.durable_seq == frozen_seq
                });
                if !synced {
                    if let Some(TabletTransition::Migration(m_mut)) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        m_mut.step = MigrationStep::Step2And3Catchup {
                            snapshot_cut_seq,
                            revoke_command_id,
                            revoke_ack,
                            frozen_target_seq,
                            last_revoke_sent_at,
                        };
                    }
                    return;
                }

                // H1 Planned Switch Lease Safety via ControlPlaneEpochGate:
                let outgoing_grant = if mig.migrating_primary {
                    self.last_lease_grant_at.get(&tid).copied()
                } else {
                    None
                };
                let alloc_base = t.allocated_epoch.max(t.epoch);
                let Ok(new_epoch) = self
                    .epoch_gate
                    .authorize_epoch_advance(
                        tid,
                        t.epoch,
                        self.leader_lease_valid(),
                        outgoing_grant,
                        revoke_ack,
                        self.clock.as_ref(),
                    )
                    .map(|ep| Epoch(ep.0.max(alloc_base.0.saturating_add(1))))
                else {
                    if let Some(TabletTransition::Migration(m_mut)) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        m_mut.step = MigrationStep::Step2And3Catchup {
                            snapshot_cut_seq,
                            revoke_command_id,
                            revoke_ack,
                            frozen_target_seq,
                            last_revoke_sent_at,
                        };
                    }
                    return;
                };

                let cutover_seq = frozen_target_seq.unwrap_or(p_rep.committed_seq);
                let source_cmd_id = self.alloc_command_id();
                let companion_cmd_id = self.alloc_command_id();
                let target_cmd_id = self.alloc_command_id();

                if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                    t_mut.allocated_epoch = new_epoch;
                    let _ = Self::extend_authoritative_lineage(
                        &mut t_mut.authoritative_lineage,
                        &p_rep.lineage,
                        cutover_seq,
                    );
                    t_mut.transition = Some(TabletTransition::Migration(ActiveMigration {
                        step: MigrationStep::Step4EpochCutover {
                            new_epoch,
                            cutover_seq,
                            source_cmd_id,
                            source_acked: false,
                            companion_cmd_id,
                            companion_acked: false,
                            target_cmd_id,
                            target_acked: false,
                            last_sent_at: now,
                        },
                        ..mig
                    }));
                }
                self.bump_raft_commit();

                self.emit_migration_step4_commands(
                    tid,
                    &mig,
                    t.epoch,
                    new_epoch,
                    cutover_seq,
                    source_cmd_id,
                    false,
                    companion_cmd_id,
                    false,
                    target_cmd_id,
                    false,
                    now,
                    outbox,
                );
            }
            MigrationStep::Step4EpochCutover {
                new_epoch,
                cutover_seq,
                source_cmd_id,
                source_acked,
                companion_cmd_id,
                companion_acked,
                target_cmd_id,
                target_acked,
                last_sent_at,
            } => {
                // Once both members of the new active `(Primary, Secondary)` pair have persisted
                // `new_epoch`, `new_epoch` is immediately authoritative (outgoing `source_node`
                // already passed `ControlPlaneEpochGate` lease revocation/expiry prior to Step 4).
                if companion_acked && target_acked {
                    self.finalize_migration_step4(tid, mig, new_epoch, cutover_seq, now, outbox);
                    return;
                }

                let (new_p, new_s, new_p_acked, new_s_acked) = if mig.migrating_primary {
                    (
                        mig.target_node,
                        mig.companion_node,
                        target_acked,
                        companion_acked,
                    )
                } else {
                    (
                        mig.companion_node,
                        mig.target_node,
                        companion_acked,
                        target_acked,
                    )
                };
                if new_p_acked && self.node_membership(new_s) == NodeMembershipState::Down {
                    // New Primary is live in `new_epoch`, but companion Secondary failed mid-cutover:
                    // commit `new_epoch` with `secondary = None` so coordinator recruits a replacement!
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        t_mut.epoch = new_epoch;
                        t_mut.primary = new_p;
                        t_mut.secondary = None;
                        t_mut.primary_caught_up = true;
                        t_mut.secondary_caught_up = false;
                        t_mut.committed_frontier = t_mut.committed_frontier.max(cutover_seq);
                        t_mut.retained_donors.insert(
                            mig.source_node,
                            RetainedDonorRecord {
                                node_id: mig.source_node,
                                clamp_watermark: None,
                                max_donatable_seq: cutover_seq,
                                is_migration_source: false,
                            },
                        );
                        t_mut.transition = None;
                    }
                    self.nodes_with_stale_tablet
                        .entry(tid)
                        .or_default()
                        .insert(mig.source_node);
                    self.nodes_with_stale_tablet
                        .entry(tid)
                        .or_default()
                        .insert(new_s);
                    return;
                }
                if !new_p_acked && self.node_membership(new_p) == NodeMembershipState::Down {
                    // Target Primary failed before promoting: if `new_s_acked` (Secondary in `new_epoch`),
                    // advance `t.epoch = new_epoch` so failover promotes `new_s` in `new_epoch + 1`.
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        if new_s_acked {
                            t_mut.epoch = new_epoch;
                            t_mut.primary = new_p;
                            t_mut.secondary = Some(new_s);
                        }
                        t_mut.transition = None;
                    }
                    self.nodes_with_stale_tablet
                        .entry(tid)
                        .or_default()
                        .insert(mig.target_node);
                    return;
                }

                let effective_source_acked = source_acked
                    || self.node_membership(mig.source_node) == NodeMembershipState::Down;
                if now.0.saturating_sub(last_sent_at.0) >= DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS {
                    if let Some(TabletTransition::Migration(ActiveMigration {
                        step:
                            MigrationStep::Step4EpochCutover {
                                last_sent_at: ts, ..
                            },
                        ..
                    })) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        *ts = now;
                    }
                    self.emit_migration_step4_commands(
                        tid,
                        &mig,
                        mig.start_epoch,
                        new_epoch,
                        cutover_seq,
                        source_cmd_id,
                        effective_source_acked,
                        companion_cmd_id,
                        companion_acked,
                        target_cmd_id,
                        target_acked,
                        now,
                        outbox,
                    );
                }
            }
            MigrationStep::Step5DropRetainedSource {
                cutover_seq,
                mut drop_cmd_id,
                mut last_sent_at,
            } => {
                let p_up = self.node_membership(t.primary) == NodeMembershipState::Up
                    && !self.raft_state.disk_lost_confirmed.contains(&t.primary);
                let s_up = t.secondary.is_some_and(|s| {
                    self.node_membership(s) == NodeMembershipState::Up
                        && !self.raft_state.disk_lost_confirmed.contains(&s)
                });
                if !p_up || !s_up {
                    // Active pair suffered a fault before Step 5 finished: preserve `mig.source_node`
                    // as a protected `RetainedSource` donor and unblock failover immediately!
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        if let Some(d) = t_mut.retained_donors.get_mut(&mig.source_node) {
                            d.is_migration_source = false;
                        }
                        t_mut.transition = None;
                    }
                    return;
                }

                // D5 Step 5 / Inv7 Dual-Replica Coverage Barrier:
                // NEVER drop `mig.source_node` before BOTH active replicas verify complete coverage!
                if !self.active_pair_dual_covered(tid) || t.committed_frontier < cutover_seq {
                    return;
                }
                if self
                    .raft_state
                    .disk_lost_confirmed
                    .contains(&mig.source_node)
                    || self.node_membership(mig.source_node) == NodeMembershipState::Down
                {
                    if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                        t_mut.retained_donors.remove(&mig.source_node);
                        t_mut.transition = None;
                    }
                    self.raft_state.migrations_completed =
                        self.raft_state.migrations_completed.saturating_add(1);
                    return;
                }
                let need_send = last_sent_at.is_none_or(|last| {
                    now.0.saturating_sub(last.0) >= DEFAULT_CP_COMMAND_RETRY_INTERVAL_NS
                });
                if need_send && self.node_membership(mig.source_node) == NodeMembershipState::Up {
                    let cmd_id = drop_cmd_id.unwrap_or_else(|| self.alloc_command_id());
                    drop_cmd_id = Some(cmd_id);
                    last_sent_at = Some(now);
                    if let Some(TabletTransition::Migration(m_mut)) = self
                        .raft_state
                        .tablets
                        .get_mut(&tid)
                        .and_then(|x| x.transition.as_mut())
                    {
                        m_mut.step = MigrationStep::Step5DropRetainedSource {
                            cutover_seq,
                            drop_cmd_id,
                            last_sent_at,
                        };
                    }
                    outbox.push(WireEnvelope {
                        from: self.node_id,
                        to: mig.source_node,
                        sent_at: now,
                        message: PacificAMessage::ControlDropReplicaReq {
                            command_id: cmd_id,
                            cp_term: self.current_term,
                            tablet_id: tid,
                            max_target_epoch: mig.start_epoch,
                        },
                    });
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_migration_step4_commands(
        &self,
        tid: TabletId,
        mig: &ActiveMigration,
        old_epoch: Epoch,
        new_epoch: Epoch,
        cutover_seq: TabletSeq,
        source_cmd_id: u64,
        source_acked: bool,
        companion_cmd_id: u64,
        companion_acked: bool,
        target_cmd_id: u64,
        target_acked: bool,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        if !source_acked {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: mig.source_node,
                sent_at: now,
                message: PacificAMessage::ControlRejoinDispositionReq {
                    command_id: source_cmd_id,
                    cp_term: self.current_term,
                    tablet_id: tid,
                    min_epoch: new_epoch,
                    max_target_epoch: old_epoch,
                    disposition: RejoinDisposition::RetainAsReadOnlyDonor {
                        catchup_from_seq: TabletSeq(cutover_seq.0.saturating_add(1)),
                    },
                },
            });
        }

        if !companion_acked {
            let (expected_role, peer) = if mig.migrating_primary {
                (TabletRole::Secondary, Some(mig.target_node))
            } else {
                (TabletRole::Primary, Some(mig.target_node))
            };
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: mig.companion_node,
                sent_at: now,
                message: PacificAMessage::ControlReconfigureIncumbentReq {
                    command_id: companion_cmd_id,
                    cp_term: self.current_term,
                    tablet_id: tid,
                    new_epoch,
                    expected_role,
                    peer,
                    peer_is_backfilling: false,
                    learner: None,
                },
            });
        }

        if !target_acked {
            let (learner_ep, prom_primary_ep, sec) = if mig.migrating_primary {
                (old_epoch, Some(new_epoch), Some(mig.companion_node))
            } else {
                (new_epoch, None, None)
            };
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: mig.target_node,
                sent_at: now,
                message: PacificAMessage::ControlPromoteLearnerReq {
                    command_id: target_cmd_id,
                    cp_term: self.current_term,
                    tablet_id: tid,
                    learner_epoch: learner_ep,
                    promote_to_primary_epoch: prom_primary_ep,
                    secondary: sec,
                    secondary_is_backfilling: false,
                },
            });
        }
    }

    fn finalize_migration_step4(
        &mut self,
        tid: TabletId,
        mig: ActiveMigration,
        new_epoch: Epoch,
        cutover_seq: TabletSeq,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let (new_p, new_s) = if mig.migrating_primary {
            (mig.target_node, mig.companion_node)
        } else {
            (mig.companion_node, mig.target_node)
        };

        if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
            t_mut.epoch = new_epoch;
            t_mut.primary = new_p;
            t_mut.secondary = Some(new_s);
            t_mut.primary_caught_up = true;
            t_mut.secondary_caught_up = true;
            t_mut.historical_holders.insert(new_p);
            t_mut.historical_holders.insert(new_s);
            t_mut.committed_frontier = t_mut.committed_frontier.max(cutover_seq);
            t_mut.retained_donors.insert(
                mig.source_node,
                RetainedDonorRecord {
                    node_id: mig.source_node,
                    clamp_watermark: None,
                    max_donatable_seq: cutover_seq,
                    is_migration_source: true,
                },
            );
            t_mut.transition = Some(TabletTransition::Migration(ActiveMigration {
                step: MigrationStep::Step5DropRetainedSource {
                    cutover_seq,
                    drop_cmd_id: None,
                    last_sent_at: None,
                },
                ..mig
            }));
        }
        if let Some(set) = self.nodes_with_stale_tablet.get_mut(&tid) {
            set.remove(&new_p);
            set.remove(&new_s);
        }
        self.nodes_with_stale_tablet
            .entry(tid)
            .or_default()
            .insert(mig.source_node);
        self.bump_raft_commit();

        outbox.push(WireEnvelope {
            from: self.node_id,
            to: new_p,
            sent_at: now,
            message: PacificAMessage::ControlAttachPeerNotice {
                cp_term: self.current_term,
                tablet_id: tid,
                epoch: new_epoch,
                secondary: Some(new_s),
                secondary_is_backfilling: false,
                learner: None,
                learner_snapshot_cut: None,
            },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_promote_primary_resp(
        &mut self,
        sender: NodeId,
        command_id: u64,
        tid: TabletId,
        new_epoch: Epoch,
        result: Result<PrimaryPromotionSnapshot>,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let Some((old_primary, cand_new_s)) =
            self.raft_state
                .tablets
                .get(&tid)
                .and_then(|t| match &t.transition {
                    Some(TabletTransition::FailoverPromoteSecondary {
                        command_id: cid,
                        old_primary,
                        new_primary,
                        new_epoch: ep,
                        candidate_new_secondary,
                        ..
                    }) if *cid == command_id && *new_primary == sender && *ep == new_epoch => {
                        Some((*old_primary, *candidate_new_secondary))
                    }
                    _ => None,
                })
        else {
            return;
        };

        let Ok(snap) = result else {
            if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                t_mut.transition = None;
            }
            return;
        };

        let s_was_caught_up = self.latest_reports.get(&(sender, tid)).map_or_else(
            || {
                self.raft_state
                    .tablets
                    .get(&tid)
                    .is_none_or(|t| t.secondary_caught_up)
            },
            |r| r.fully_caught_up,
        );
        let healthy_donor = self.pick_healthy_donor_for_tablet(tid).unwrap_or(sender);

        let enroll_cmd_id = cand_new_s.map(|_| self.alloc_command_id());
        let mut enroll_reg = None;
        let membership_map = &self.node_membership;
        let disk_lost_set = &self.raft_state.disk_lost_confirmed;

        if let Some(set) = self.nodes_with_stale_tablet.get_mut(&tid) {
            set.remove(&sender);
        }
        if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
            let _ = Self::extend_authoritative_lineage(
                &mut t_mut.authoritative_lineage,
                &snap.lineage,
                snap.committed_seq,
            );
            if let Some(tr) = snap.historical_time_range {
                Self::merge_time_bounds(&mut t_mut.historical_time_bounds, &[tr]);
            }
            t_mut.epoch = new_epoch;
            t_mut.primary = sender;
            t_mut.secondary = None;
            t_mut.primary_caught_up = s_was_caught_up;
            t_mut.secondary_caught_up = false;
            t_mut.committed_frontier = t_mut.committed_frontier.max(snap.committed_seq);
            self.nodes_with_stale_tablet
                .entry(tid)
                .or_default()
                .insert(old_primary);
            self.raft_state.failovers_completed =
                self.raft_state.failovers_completed.saturating_add(1);

            // M2: If promoted Secondary itself still had unbackfilled history from `old_primary`,
            // configure its source state (`PeerTemporarilyOffline` or `PermanentDataLossConfirmed` or intact donor)!
            if !s_was_caught_up {
                let intact_donor = t_mut
                    .retained_donors
                    .values()
                    .find(|d| {
                        membership_map.get(&d.node_id) == Some(&NodeMembershipState::Up)
                            && !disk_lost_set.contains(&d.node_id)
                            && d.max_donatable_seq > TabletSeq::ZERO
                    })
                    .map(|d| d.node_id);

                let offline_holder = t_mut
                    .historical_holders
                    .iter()
                    .copied()
                    .find(|&h| !disk_lost_set.contains(&h) && h != sender);

                let (src_state, pref_donor) = if let Some(d_id) = intact_donor {
                    (
                        BackfillSourceState::PeerHealthy { source_node: d_id },
                        Some(d_id),
                    )
                } else if let Some(offline_id) = offline_holder {
                    (
                        BackfillSourceState::PeerTemporarilyOffline {
                            source_node: offline_id,
                        },
                        None,
                    )
                } else if let Some((lost_src, lost_ep)) = t_mut.confirmed_permanent_loss {
                    (
                        BackfillSourceState::PermanentDataLossConfirmed {
                            source_node: lost_src,
                            lost_epoch: lost_ep,
                        },
                        None,
                    )
                } else if disk_lost_set.contains(&old_primary) && t_mut.retained_donors.is_empty() {
                    let lost_ep = Epoch(new_epoch.0.saturating_sub(1).max(1));
                    t_mut.confirmed_permanent_loss = Some((old_primary, lost_ep));
                    (
                        BackfillSourceState::PermanentDataLossConfirmed {
                            source_node: old_primary,
                            lost_epoch: lost_ep,
                        },
                        None,
                    )
                } else {
                    (
                        BackfillSourceState::PeerTemporarilyOffline {
                            source_node: old_primary,
                        },
                        None,
                    )
                };

                outbox.push(WireEnvelope {
                    from: self.node_id,
                    to: sender,
                    sent_at: now,
                    message: PacificAMessage::ControlUpdateBackfillSource {
                        cp_term: self.current_term,
                        tablet_id: tid,
                        source_state: src_state,
                        preferred_donor: pref_donor,
                    },
                });
            }

            if let (Some(target), Some(cid)) = (cand_new_s, enroll_cmd_id) {
                let hist_tr = t_mut.historical_time_bounds.or(snap.historical_time_range);
                let pref = if s_was_caught_up {
                    sender
                } else {
                    healthy_donor
                };
                if let Ok(reg) = Self::build_backfilling_registration(
                    t_mut.scope_group,
                    tid,
                    t_mut.slot_range,
                    new_epoch,
                    snap.committed_seq,
                    snap.max_local_by_slot.clone(),
                    hist_tr,
                    pref,
                ) {
                    if snap.committed_seq > TabletSeq::ZERO {
                        t_mut.secondary_pending_seq_gaps =
                            SeqRange::new(TabletSeq::FIRST, snap.committed_seq)
                                .into_iter()
                                .collect();
                        t_mut.secondary_pending_time_gaps = hist_tr.into_iter().collect();
                    }
                    let init_src_state = if !s_was_caught_up && snap.committed_seq > TabletSeq::ZERO
                    {
                        t_mut
                            .confirmed_permanent_loss
                            .map(|(source_node, lost_epoch)| {
                                BackfillSourceState::PermanentDataLossConfirmed {
                                    source_node,
                                    lost_epoch,
                                }
                            })
                    } else {
                        None
                    };
                    enroll_reg = Some((
                        target,
                        cid,
                        reg,
                        snap.portable_retry_ledger.clone(),
                        pref,
                        init_src_state,
                    ));
                    t_mut.transition = Some(TabletTransition::EnrollBackfillingSecondary {
                        command_id: cid,
                        target_node: target,
                        epoch: new_epoch,
                        backfill_cut_seq: snap.committed_seq,
                        max_local_by_slot: snap.max_local_by_slot,
                        portable_retry_ledger: snap.portable_retry_ledger,
                        historical_time_range: hist_tr,
                        preferred_donor: pref,
                        last_sent_at: now,
                    });
                } else {
                    t_mut.transition = None;
                }
            } else {
                t_mut.transition = None;
            }
        }
        self.bump_raft_commit();

        if let Some((target, cid, reg, ledger, pref, init_src_state)) = enroll_reg {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: target,
                sent_at: now,
                message: PacificAMessage::ControlEnrollReplicaReq {
                    command_id: cid,
                    cp_term: self.current_term,
                    registration: reg,
                    portable_retry_ledger: ledger,
                    primary_node: sender,
                    preferred_donor: Some(pref),
                    initial_source_state: init_src_state,
                },
            });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_reconfigure_incumbent_resp(
        &mut self,
        sender: NodeId,
        command_id: u64,
        tid: TabletId,
        new_epoch: Epoch,
        result: Result<PrimaryPromotionSnapshot>,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        // Check if this belongs to Migration Step 4 companion reconfiguration:
        if let Some(TabletTransition::Migration(mig_mut)) = self
            .raft_state
            .tablets
            .get_mut(&tid)
            .and_then(|t| t.transition.as_mut())
        {
            if let MigrationStep::Step4EpochCutover {
                new_epoch: ep,
                companion_cmd_id,
                companion_acked,
                ..
            } = &mut mig_mut.step
            {
                if *companion_cmd_id == command_id
                    && *ep == new_epoch
                    && sender == mig_mut.companion_node
                {
                    if result.is_ok() {
                        *companion_acked = true;
                    }
                    let mig_clone = mig_mut.clone();
                    self.step_migration(tid, mig_clone, now, outbox);
                    return;
                }
            }
        }

        let Some((old_sec, new_sec)) =
            self.raft_state
                .tablets
                .get(&tid)
                .and_then(|t| match &t.transition {
                    Some(TabletTransition::ReplaceFailedSecondary {
                        command_id: cid,
                        old_secondary,
                        new_secondary,
                        new_epoch: ep,
                        ..
                    }) if *cid == command_id && t.primary == sender && *ep == new_epoch => {
                        Some((*old_secondary, *new_secondary))
                    }
                    _ => None,
                })
        else {
            return;
        };

        let Ok(snap) = result else {
            if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                t_mut.transition = None;
            }
            return;
        };

        let cid = self.alloc_command_id();
        let pref_donor = self.pick_healthy_donor_for_tablet(tid).unwrap_or(sender);
        let mut enroll_msg = None;

        if let Some(set) = self.nodes_with_stale_tablet.get_mut(&tid) {
            set.remove(&sender);
        }
        if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
            let _ = Self::extend_authoritative_lineage(
                &mut t_mut.authoritative_lineage,
                &snap.lineage,
                snap.committed_seq,
            );
            if let Some(tr) = snap.historical_time_range {
                Self::merge_time_bounds(&mut t_mut.historical_time_bounds, &[tr]);
            }
            t_mut.epoch = new_epoch;
            t_mut.secondary = None;
            t_mut.secondary_caught_up = false;
            t_mut.committed_frontier = t_mut.committed_frontier.max(snap.committed_seq);
            if let Some(os) = old_sec {
                self.nodes_with_stale_tablet
                    .entry(tid)
                    .or_default()
                    .insert(os);
            }
            let hist_tr = t_mut.historical_time_bounds.or(snap.historical_time_range);
            if let Ok(reg) = Self::build_backfilling_registration(
                t_mut.scope_group,
                tid,
                t_mut.slot_range,
                new_epoch,
                snap.committed_seq,
                snap.max_local_by_slot.clone(),
                hist_tr,
                pref_donor,
            ) {
                if snap.committed_seq > TabletSeq::ZERO {
                    t_mut.secondary_pending_seq_gaps =
                        SeqRange::new(TabletSeq::FIRST, snap.committed_seq)
                            .into_iter()
                            .collect();
                    t_mut.secondary_pending_time_gaps = hist_tr.into_iter().collect();
                }
                let init_src_state =
                    if !t_mut.primary_caught_up && snap.committed_seq > TabletSeq::ZERO {
                        t_mut
                            .confirmed_permanent_loss
                            .map(|(source_node, lost_epoch)| {
                                BackfillSourceState::PermanentDataLossConfirmed {
                                    source_node,
                                    lost_epoch,
                                }
                            })
                    } else {
                        None
                    };
                enroll_msg = Some((reg, snap.portable_retry_ledger.clone(), init_src_state));
                t_mut.transition = Some(TabletTransition::EnrollBackfillingSecondary {
                    command_id: cid,
                    target_node: new_sec,
                    epoch: new_epoch,
                    backfill_cut_seq: snap.committed_seq,
                    max_local_by_slot: snap.max_local_by_slot,
                    portable_retry_ledger: snap.portable_retry_ledger,
                    historical_time_range: hist_tr,
                    preferred_donor: pref_donor,
                    last_sent_at: now,
                });
            } else {
                t_mut.transition = None;
            }
        }
        self.bump_raft_commit();

        if let Some((reg, ledger, init_src_state)) = enroll_msg {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: new_sec,
                sent_at: now,
                message: PacificAMessage::ControlEnrollReplicaReq {
                    command_id: cid,
                    cp_term: self.current_term,
                    registration: reg,
                    portable_retry_ledger: ledger,
                    primary_node: sender,
                    preferred_donor: Some(pref_donor),
                    initial_source_state: init_src_state,
                },
            });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_enroll_replica_resp(
        &mut self,
        sender: NodeId,
        command_id: u64,
        tid: TabletId,
        epoch: Epoch,
        result: Result<()>,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        // Case A: D5 Migration Step 1 Learner enrolled -> advance to Step 2 & 3!
        let mig_step1 = self
            .raft_state
            .tablets
            .get(&tid)
            .and_then(|t| match &t.transition {
                Some(TabletTransition::Migration(m)) => match m.step {
                    MigrationStep::Step1AddLearner {
                        command_id: cid,
                        snapshot_cut_seq,
                        ..
                    } if cid == command_id && m.target_node == sender => Some((
                        t.primary,
                        t.secondary,
                        t.secondary_caught_up,
                        snapshot_cut_seq,
                    )),
                    _ => None,
                },
                _ => None,
            });

        if let Some((primary, secondary, sec_caught_up, snap_cut)) = mig_step1 {
            if result.is_err() {
                if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                    t_mut.transition = None;
                }
                return;
            }
            if let Some(TabletTransition::Migration(m_mut)) = self
                .raft_state
                .tablets
                .get_mut(&tid)
                .and_then(|t| t.transition.as_mut())
            {
                m_mut.step = MigrationStep::Step2And3Catchup {
                    snapshot_cut_seq: snap_cut,
                    revoke_command_id: None,
                    revoke_ack: None,
                    frozen_target_seq: None,
                    last_revoke_sent_at: None,
                };
            }
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: primary,
                sent_at: now,
                message: PacificAMessage::ControlAttachPeerNotice {
                    cp_term: self.current_term,
                    tablet_id: tid,
                    epoch,
                    secondary,
                    secondary_is_backfilling: !sec_caught_up,
                    learner: Some(sender),
                    learner_snapshot_cut: Some(snap_cut),
                },
            });
            return;
        }

        // Case B: BackfillingSecondary enrolled -> attach to Primary!
        let Some(backfill_cut) =
            self.raft_state
                .tablets
                .get(&tid)
                .and_then(|t| match &t.transition {
                    Some(TabletTransition::EnrollBackfillingSecondary {
                        command_id: cid,
                        target_node,
                        epoch: ep,
                        backfill_cut_seq,
                        ..
                    }) if *cid == command_id && *target_node == sender && *ep == epoch => {
                        Some(*backfill_cut_seq)
                    }
                    _ => None,
                })
        else {
            return;
        };

        if result.is_err() {
            if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                t_mut.transition = None;
            }
            return;
        }

        let mut primary_node = NodeId::INVALID;
        let mut perm_loss_to_sync: Option<BackfillSourceState> = None;
        if let Some(set) = self.nodes_with_stale_tablet.get_mut(&tid) {
            set.remove(&sender);
        }
        if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
            primary_node = t_mut.primary;
            t_mut.secondary = Some(sender);
            t_mut.secondary_caught_up = backfill_cut == TabletSeq::ZERO;
            if backfill_cut == TabletSeq::ZERO {
                t_mut.secondary_pending_seq_gaps.clear();
                t_mut.secondary_pending_time_gaps.clear();
                t_mut.historical_holders.insert(sender);
            }
            if !t_mut.primary_caught_up && backfill_cut > TabletSeq::ZERO {
                if let Some((source_node, lost_epoch)) = t_mut.confirmed_permanent_loss {
                    perm_loss_to_sync = Some(BackfillSourceState::PermanentDataLossConfirmed {
                        source_node,
                        lost_epoch,
                    });
                }
            }
            t_mut.transition = None;
            self.raft_state.secondary_replacements_completed = self
                .raft_state
                .secondary_replacements_completed
                .saturating_add(1);
        }
        self.bump_raft_commit();

        if let Some(perm_st) = perm_loss_to_sync {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: sender,
                sent_at: now,
                message: PacificAMessage::ControlUpdateBackfillSource {
                    cp_term: self.current_term,
                    tablet_id: tid,
                    source_state: perm_st,
                    preferred_donor: None,
                },
            });
        }

        if primary_node.is_valid() {
            outbox.push(WireEnvelope {
                from: self.node_id,
                to: primary_node,
                sent_at: now,
                message: PacificAMessage::ControlAttachPeerNotice {
                    cp_term: self.current_term,
                    tablet_id: tid,
                    epoch,
                    secondary: Some(sender),
                    secondary_is_backfilling: backfill_cut > TabletSeq::ZERO,
                    learner: None,
                    learner_snapshot_cut: None,
                },
            });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_promote_learner_resp(
        &mut self,
        sender: NodeId,
        command_id: u64,
        tid: TabletId,
        final_epoch: Epoch,
        result: Result<TabletSeq>,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        if let Some(TabletTransition::Migration(mig_mut)) = self
            .raft_state
            .tablets
            .get_mut(&tid)
            .and_then(|t| t.transition.as_mut())
        {
            if let MigrationStep::Step4EpochCutover {
                new_epoch,
                target_cmd_id,
                target_acked,
                ..
            } = &mut mig_mut.step
            {
                if *target_cmd_id == command_id
                    && *new_epoch == final_epoch
                    && sender == mig_mut.target_node
                    && result.is_ok()
                {
                    *target_acked = true;
                    let mig_clone = mig_mut.clone();
                    self.step_migration(tid, mig_clone, now, outbox);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_revoke_lease_resp(
        &mut self,
        sender: NodeId,
        command_id: u64,
        ack: RevokeLeaseAck,
        frozen_durable_seq: TabletSeq,
        frozen_committed_seq: TabletSeq,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        let tid = ack.tablet_id;
        if let Some(rep) = self.latest_reports.get_mut(&(sender, tid)) {
            rep.durable_seq = rep.durable_seq.max(frozen_durable_seq);
            rep.committed_seq = rep.committed_seq.max(frozen_committed_seq);
        }
        let cur_primary = self.raft_state.tablets.get(&tid).map(|t| t.primary);
        if let Some(TabletTransition::Migration(mig_mut)) = self
            .raft_state
            .tablets
            .get_mut(&tid)
            .and_then(|t| t.transition.as_mut())
        {
            if Some(sender) == cur_primary {
                if let MigrationStep::Step2And3Catchup {
                    revoke_command_id: Some(cid),
                    revoke_ack,
                    frozen_target_seq,
                    ..
                } = &mut mig_mut.step
                {
                    if *cid == command_id {
                        *frozen_target_seq = Some(frozen_durable_seq);
                        if mig_mut.migrating_primary {
                            *revoke_ack = Some(ack);
                        }
                        let mig_clone = mig_mut.clone();
                        self.step_migration(tid, mig_clone, now, outbox);
                    }
                }
            }
        }
    }

    fn handle_rejoin_disposition_resp(
        &mut self,
        sender: NodeId,
        command_id: u64,
        tid: TabletId,
        result: Result<()>,
        now: MonoInstant,
        outbox: &mut Vec<WireEnvelope<PacificAMessage>>,
    ) {
        if self
            .rejoin_cmd_in_flight
            .get(&(sender, tid))
            .is_some_and(|&(cid, _)| cid == command_id)
        {
            self.rejoin_cmd_in_flight.remove(&(sender, tid));
        }

        // Check if this belongs to D5 Migration Step 4 source -> RetainedSource transition!
        if let Some(TabletTransition::Migration(mig_mut)) = self
            .raft_state
            .tablets
            .get_mut(&tid)
            .and_then(|t| t.transition.as_mut())
        {
            if let MigrationStep::Step4EpochCutover {
                source_cmd_id,
                source_acked,
                ..
            } = &mut mig_mut.step
            {
                if *source_cmd_id == command_id && sender == mig_mut.source_node && result.is_ok() {
                    *source_acked = true;
                    let mig_clone = mig_mut.clone();
                    self.step_migration(tid, mig_clone, now, outbox);
                    return;
                }
            }
        }

        // If a donor was retained, notify any active replica waiting on historical backfill!
        if result.is_ok() {
            let reclaim_now = self.safe_to_reclaim_stale_replica(tid);
            let cur_ep = self
                .raft_state
                .tablets
                .get(&tid)
                .map_or(Epoch::ZERO, |t| t.epoch);
            let is_retained_donor = self
                .raft_state
                .tablets
                .get(&tid)
                .is_some_and(|t| t.retained_donors.contains_key(&sender));

            if is_retained_donor && !reclaim_now {
                if let Some(rep) = self.latest_reports.get_mut(&(sender, tid)) {
                    rep.role = TabletRole::RetainedSource;
                    rep.fenced_epoch = rep.fenced_epoch.max(cur_ep);
                }
                self.notify_recovered_donor_if_needed(tid, sender, now, outbox);
            } else {
                // Wiped (`WipeAndRebuildAsLearner` / `SafeToRetireOrCatchUp` / zero-prefix divergent)
                if let Some(set) = self.nodes_with_stale_tablet.get_mut(&tid) {
                    set.remove(&sender);
                }
                self.latest_reports.remove(&(sender, tid));
                if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
                    if sender != t_mut.primary && Some(sender) != t_mut.secondary {
                        t_mut.historical_holders.remove(&sender);
                    }
                    if !t_mut
                        .retained_donors
                        .get(&sender)
                        .is_some_and(|d| d.is_migration_source)
                    {
                        t_mut.retained_donors.remove(&sender);
                    }
                }
            }
        }
    }

    fn handle_drop_replica_resp(
        &mut self,
        sender: NodeId,
        command_id: u64,
        tid: TabletId,
        result: Result<()>,
    ) {
        if result.is_err() {
            return;
        }
        if let Some(set) = self.nodes_with_stale_tablet.get_mut(&tid) {
            set.remove(&sender);
        }
        self.latest_reports.remove(&(sender, tid));

        let completed_mig =
            self.raft_state
                .tablets
                .get(&tid)
                .is_some_and(|t| match &t.transition {
                    Some(TabletTransition::Migration(m)) => matches!(
                        m.step,
                        MigrationStep::Step5DropRetainedSource {
                            drop_cmd_id: Some(cid),
                            ..
                        } if cid == command_id && m.source_node == sender
                    ),
                    _ => false,
                });

        if let Some(t_mut) = self.raft_state.tablets.get_mut(&tid) {
            if sender != t_mut.primary && Some(sender) != t_mut.secondary {
                t_mut.historical_holders.remove(&sender);
            }
            t_mut.retained_donors.remove(&sender);
            if completed_mig {
                t_mut.transition = None;
                self.raft_state.migrations_completed =
                    self.raft_state.migrations_completed.saturating_add(1);
            }
        }
        self.bump_raft_commit();
    }
}

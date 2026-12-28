// SPDX-License-Identifier: Apache-2.0
//! Recoverable M1/M2 Raft membership operations and background reconciler (§3).
//!
//! All membership transitions (voter relocation, drained learner removal, joint-consensus
//! finalization, leadership handoff off a departing learner, and tombstoned learner cleanup)
//! share the same pure applied-state classifiers and leader executor under the §3.1 lock order:
//! `backup_admission permit -> member_ops_gate -> version_gate -> short state read`.

use super::*;
use crate::peer_rpc::{AdminCall, GATEWAY_SENDER_ID};

/// Expected starting Raft membership generation `(M0, A)` for ABA-safe voter relocation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RelocatePrecondition {
    pub expected_membership_log_id: Option<CpLogId>,
    pub expected_voters: BTreeSet<u64>,
}

/// Consistent applied control-plane snapshot inspected by all M1/M2 classifiers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AppliedMemberView {
    pub term: u64,
    pub applied_log_id: CpLogId,
    pub membership_log_id: Option<CpLogId>,
    pub voter_configs: Vec<BTreeSet<u64>>,
    pub all_members: BTreeSet<u64>,
    pub learners: BTreeSet<u64>,
    pub storage_nodes: BTreeSet<u64>,
    pub draining_nodes: BTreeSet<u64>,
    pub removed_nodes: BTreeSet<u64>,
    pub has_expansion: bool,
    pub catalog_version: u64,
    pub referenced_nodes: BTreeSet<u64>,
    pub leader: Option<u64>,
}

impl AppliedMemberView {
    /// Sorted IDs of tombstoned nodes (`removed_nodes`) that are still present in Raft membership.
    pub(crate) fn pending_removals(&self) -> Vec<u64> {
        self.removed_nodes
            .iter()
            .copied()
            .filter(|id| self.all_members.contains(id))
            .collect()
    }

    /// True when Raft is in a single voter configuration and the current leader is no longer a
    /// voter in that configuration (retained learner awaiting leadership handoff).
    #[cfg(test)]
    pub(crate) fn pending_handoff(&self) -> bool {
        self.voter_configs.len() == 1
            && self
                .leader
                .is_some_and(|leader| !self.voter_configs[0].contains(&leader))
    }
}

/// Validated one-for-one joint voter relocation pair `[old_voters, new_voters]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct JointPair {
    pub old_voter: u64,
    pub new_voter: u64,
    pub old_voters: BTreeSet<u64>,
    pub new_voters: BTreeSet<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RelocateAction {
    StartFresh {
        target: BTreeSet<u64>,
    },
    FinalizeJoint {
        target: BTreeSet<u64>,
        joint_membership_log_id: Option<CpLogId>,
    },
    AlreadySatisfied {
        target: BTreeSet<u64>,
    },
    Busy(String),
    Conflict(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RemoveAction {
    RemoveCatalogAndLearner,
    FinalizeLearnerRemoval { membership_log_id: Option<CpLogId> },
    AlreadyRemoved,
    Busy(String),
    Reject(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReconcileAction {
    None,
    FinalizeJoint {
        target: BTreeSet<u64>,
        joint_membership_log_id: Option<CpLogId>,
    },
    HandoffLeader {
        target_voters: BTreeSet<u64>,
    },
    FinalizeLearnerRemoval {
        node_id: u64,
        membership_log_id: Option<CpLogId>,
    },
    Anomaly(String),
}

pub(crate) fn collect_referenced_nodes(catalog: &CpReplicatedCatalog) -> BTreeSet<u64> {
    let mut refs = BTreeSet::new();
    for t in catalog.tablets.values() {
        refs.insert(t.primary);
        if let Some(sec) = t.secondary {
            refs.insert(sec);
        }
        refs.extend(t.retained_donors.keys().copied());
        if let Some(m) = &t.active_migration {
            refs.insert(m.source_node);
            refs.insert(m.target_node);
            refs.insert(m.companion_node);
        }
    }
    refs
}

/// Pure status helper for `SocketControlPlane::status()` from applied `CpStoreInner` state.
pub(super) fn applied_status_fields(
    state: &CpStoreInner,
    current_leader: Option<u64>,
) -> (Vec<Vec<u64>>, Option<CpLogId>, Vec<u64>, bool) {
    let membership = state.last_membership.membership();
    let voter_configs_sets = membership.get_joint_config();
    let applied_voter_configs: Vec<Vec<u64>> = voter_configs_sets
        .iter()
        .map(|cfg| cfg.iter().copied().collect())
        .collect();
    let membership_log_id = *state.last_membership.log_id();
    let all_members: BTreeSet<u64> = membership.nodes().map(|(&id, _)| id).collect();
    let pending_removals: Vec<u64> = state
        .catalog
        .removed_nodes
        .iter()
        .copied()
        .filter(|id| all_members.contains(id))
        .collect();
    let pending_handoff = voter_configs_sets.len() == 1
        && current_leader.is_some_and(|l| !voter_configs_sets[0].contains(&l));
    (
        applied_voter_configs,
        membership_log_id,
        pending_removals,
        pending_handoff,
    )
}

/// Validates that a joint voter configuration has the exact 1-for-1 relocation shape `[A, B]`
/// where `A` and `B` are equal-size (>= 3) voter sets differing by one departing voter and one
/// promoting voter, both present in `storage_nodes` and absent from `removed_nodes`.
pub(crate) fn classify_joint_pair(view: &AppliedMemberView) -> Result<JointPair, String> {
    if view.voter_configs.len() != 2 {
        return Err(format!(
            "expected 2 joint voter configs, found {}",
            view.voter_configs.len()
        ));
    }
    let old_voters = &view.voter_configs[0];
    let new_voters = &view.voter_configs[1];
    if old_voters.len() < 3 || old_voters.len() != new_voters.len() {
        return Err(format!(
            "unsupported joint voter config sizes: old={old_voters:?}, new={new_voters:?}"
        ));
    }
    let departing: Vec<u64> = old_voters.difference(new_voters).copied().collect();
    let promoting: Vec<u64> = new_voters.difference(old_voters).copied().collect();
    if departing.len() != 1 || promoting.len() != 1 {
        return Err(format!(
            "joint voter config is not a single-voter relocation: old={old_voters:?}, new={new_voters:?}"
        ));
    }
    let old_voter = departing[0];
    let new_voter = promoting[0];
    if !view.storage_nodes.contains(&old_voter) || !view.storage_nodes.contains(&new_voter) {
        return Err(format!(
            "joint voters ({old_voter} -> {new_voter}) must both exist in active storage_nodes"
        ));
    }
    if view.removed_nodes.contains(&old_voter) || view.removed_nodes.contains(&new_voter) {
        return Err(format!(
            "joint voters ({old_voter} -> {new_voter}) conflict with removed_nodes tombstones"
        ));
    }
    Ok(JointPair {
        old_voter,
        new_voter,
        old_voters: old_voters.clone(),
        new_voters: new_voters.clone(),
    })
}

/// Classifies an M1 voter relocation `old_voter -> new_voter` against the applied membership view.
pub(crate) fn classify_relocate(
    view: &AppliedMemberView,
    old_voter: u64,
    new_voter: u64,
    precondition: Option<&RelocatePrecondition>,
) -> RelocateAction {
    if old_voter == 0 || new_voter == 0 || old_voter == new_voter {
        return RelocateAction::Conflict(
            "old_voter and new_voter must be distinct node IDs >= 1".into(),
        );
    }
    for id in [old_voter, new_voter] {
        if view.storage_nodes.contains(&id) && view.removed_nodes.contains(&id) {
            return RelocateAction::Conflict(format!(
                "contradictory catalog state: node {id} is present in both storage_nodes and removed_nodes"
            ));
        }
    }
    if let Some(pre) = precondition {
        if pre.expected_voters.len() < 3 {
            return RelocateAction::Conflict(
                "voter relocation precondition requires >= 3 expected_voters".into(),
            );
        }
        if !pre.expected_voters.contains(&old_voter) {
            return RelocateAction::Conflict(format!(
                "invalid precondition: old_voter {old_voter} is not in expected_voters {:?}",
                pre.expected_voters
            ));
        }
        if pre.expected_voters.contains(&new_voter) {
            return RelocateAction::Conflict(format!(
                "invalid precondition: new_voter {new_voter} is already in expected_voters {:?}",
                pre.expected_voters
            ));
        }
    }

    match view.voter_configs.len() {
        2 => match classify_joint_pair(view) {
            Err(reason) => RelocateAction::Conflict(format!(
                "refusing to finalize malformed joint voter configuration: {reason}"
            )),
            Ok(joint) => {
                if joint.old_voter == old_voter && joint.new_voter == new_voter {
                    if let Some(pre) = precondition {
                        if pre.expected_voters != joint.old_voters {
                            return RelocateAction::Conflict(format!(
                                "stale voter relocation precondition: expected_voters {:?} does not match joint source {:?}",
                                pre.expected_voters, joint.old_voters
                            ));
                        }
                        if let (Some(m0), Some(mj)) =
                            (pre.expected_membership_log_id, view.membership_log_id)
                        {
                            if m0.index > mj.index {
                                return RelocateAction::Conflict(format!(
                                    "stale voter relocation precondition: expected_membership_log_id {m0} is newer than joint membership {mj}"
                                ));
                            }
                        }
                    }
                    RelocateAction::FinalizeJoint {
                        target: joint.new_voters,
                        joint_membership_log_id: view.membership_log_id,
                    }
                } else {
                    RelocateAction::Busy(format!(
                        "another voter relocation ({} -> {}) is currently in joint consensus; retry after it finishes",
                        joint.old_voter, joint.new_voter
                    ))
                }
            }
        },
        1 => {
            let current = &view.voter_configs[0];
            let old_is_learner_or_removed =
                view.learners.contains(&old_voter) || view.removed_nodes.contains(&old_voter);
            if let Some(pre) = precondition {
                let mut expected_b = pre.expected_voters.clone();
                expected_b.remove(&old_voter);
                expected_b.insert(new_voter);
                if *current == expected_b
                    && current.contains(&new_voter)
                    && !current.contains(&old_voter)
                    && old_is_learner_or_removed
                {
                    return RelocateAction::AlreadySatisfied {
                        target: current.clone(),
                    };
                }
                if *current != pre.expected_voters
                    || view.membership_log_id != pre.expected_membership_log_id
                {
                    return RelocateAction::Conflict(format!(
                        "stale voter relocation precondition: expected membership {:?} with voters {:?}, applied membership is {:?} with voters {:?}",
                        pre.expected_membership_log_id,
                        pre.expected_voters,
                        view.membership_log_id,
                        current
                    ));
                }
            } else if current.contains(&new_voter)
                && !current.contains(&old_voter)
                && old_is_learner_or_removed
            {
                return RelocateAction::AlreadySatisfied {
                    target: current.clone(),
                };
            }

            if current.len() < 3 {
                return RelocateAction::Conflict(
                    "voter relocation requires a multi-voter cluster (>= 3 voters)".into(),
                );
            }
            if !current.contains(&old_voter) {
                return RelocateAction::Conflict(format!(
                    "old_voter {old_voter} is not an active Raft voter (voters={current:?})"
                ));
            }
            if current.contains(&new_voter) {
                return RelocateAction::Conflict(format!(
                    "new_voter {new_voter} is already an active Raft voter"
                ));
            }
            if view.removed_nodes.contains(&old_voter) || view.removed_nodes.contains(&new_voter) {
                return RelocateAction::Conflict(format!(
                    "cannot relocate involving removed node ({old_voter} -> {new_voter})"
                ));
            }
            if !view.learners.contains(&new_voter) {
                return RelocateAction::Conflict(format!(
                    "new_voter {new_voter} must already be an enrolled Raft learner"
                ));
            }
            if !view.storage_nodes.contains(&new_voter) {
                return RelocateAction::Conflict(format!(
                    "new_voter {new_voter} is not an active storage node"
                ));
            }
            if view.draining_nodes.contains(&new_voter) {
                return RelocateAction::Conflict(format!(
                    "cannot promote draining node {new_voter} to Raft voter"
                ));
            }
            let pending_removals = view.pending_removals();
            if !pending_removals.is_empty() {
                return RelocateAction::Busy(format!(
                    "pending tombstoned learner removal ({pending_removals:?}) must finish before starting a new voter relocation"
                ));
            }
            let mut target = current.clone();
            target.remove(&old_voter);
            target.insert(new_voter);
            RelocateAction::StartFresh { target }
        }
        other => RelocateAction::Conflict(format!(
            "cannot relocate voter with unexpected voter config count {other}"
        )),
    }
}

/// Enforces that retiring `removing_node` retains a strict majority of `founding_peers` among
/// active `storage_nodes` so fixed founding-quorum metadata (`cluster_meta.json`) remains readable
/// and writable (§3.3). Returns `(active_founding, remaining_founding)`.
pub(crate) fn check_founding_metadata_majority(
    founding_peers: &BTreeSet<u64>,
    active_storage_nodes: &BTreeSet<u64>,
    removing_node: u64,
) -> Result<(BTreeSet<u64>, BTreeSet<u64>), String> {
    let active_founding: BTreeSet<u64> = founding_peers
        .iter()
        .copied()
        .filter(|id| active_storage_nodes.contains(id))
        .collect();
    let mut remaining_founding = active_founding.clone();
    remaining_founding.remove(&removing_node);
    if founding_peers.contains(&removing_node)
        && remaining_founding.len() <= founding_peers.len() / 2
    {
        return Err(format!(
            "cannot remove founding peer {removing_node}: only {} of {} founding metadata peers ({remaining_founding:?}) would remain active; strict majority (> {}) is required",
            remaining_founding.len(),
            founding_peers.len(),
            founding_peers.len() / 2
        ));
    }
    Ok((active_founding, remaining_founding))
}

/// Classifies an M2 storage-node removal against the applied catalog and Raft membership view.
pub(crate) fn classify_remove(view: &AppliedMemberView, node_id: u64) -> RemoveAction {
    if node_id == 0 {
        return RemoveAction::Reject("unknown storage node 0".into());
    }
    if view.storage_nodes.contains(&node_id) && view.removed_nodes.contains(&node_id) {
        return RemoveAction::Reject(format!(
            "contradictory catalog state for node {node_id}: present in both storage_nodes and removed_nodes"
        ));
    }
    if view.voter_configs.len() != 1 {
        return RemoveAction::Busy(
            "cannot remove node while a Raft membership change is in progress; retry after joint consensus finishes"
                .into(),
        );
    }
    let voters = &view.voter_configs[0];
    if view.storage_nodes.contains(&node_id) {
        if voters.contains(&node_id) {
            return RemoveAction::Reject(format!(
                "cannot remove node {node_id}: node is an active Raft voter; relocate its voter role first"
            ));
        }
        if view.leader == Some(node_id) {
            return RemoveAction::Busy(format!(
                "cannot remove node {node_id} while it still leads Raft; wait for leadership handoff"
            ));
        }
        if view.storage_nodes.len() <= 3 {
            return RemoveAction::Reject(format!(
                "cannot remove node {node_id}: at least 3 storage nodes must remain"
            ));
        }
        if view.has_expansion {
            return RemoveAction::Reject(format!(
                "cannot remove node {node_id} while an expansion or rebalance is in progress"
            ));
        }
        if !view.draining_nodes.contains(&node_id) {
            return RemoveAction::Reject(format!(
                "cannot remove node {node_id}: node must be drained first"
            ));
        }
        if view.referenced_nodes.contains(&node_id) {
            return RemoveAction::Reject(format!(
                "cannot remove node {node_id}: node still holds active tablets, donors, or migrations"
            ));
        }
        return RemoveAction::RemoveCatalogAndLearner;
    }

    if view.removed_nodes.contains(&node_id) {
        if voters.contains(&node_id) {
            return RemoveAction::Reject(format!(
                "anomalous state: tombstoned node {node_id} is still an active Raft voter"
            ));
        }
        if view.referenced_nodes.contains(&node_id) {
            return RemoveAction::Reject(format!(
                "anomalous state: tombstoned node {node_id} is still referenced by tablets, donors, or migrations"
            ));
        }
        if view.all_members.contains(&node_id) {
            if view.leader == Some(node_id) {
                return RemoveAction::Busy(format!(
                    "tombstoned node {node_id} still leads Raft; wait for leadership handoff"
                ));
            }
            return RemoveAction::FinalizeLearnerRemoval {
                membership_log_id: view.membership_log_id,
            };
        }
        return RemoveAction::AlreadyRemoved;
    }

    RemoveAction::Reject(format!(
        "unknown storage node {node_id} (never registered or join not yet committed in catalog)"
    ))
}

/// Classifies the single highest-priority background membership reconciliation step:
/// 1) Finalize a legal 1-for-1 joint consensus configuration `[A, B] -> B`.
/// 2) Hand off leadership if the current leader is a retained learner outside `B`.
/// 3) Remove the lowest-ID tombstoned learner still present in Raft membership.
pub(crate) fn classify_reconcile(view: &AppliedMemberView) -> ReconcileAction {
    match view.voter_configs.len() {
        2 => match classify_joint_pair(view) {
            Ok(joint) => ReconcileAction::FinalizeJoint {
                target: joint.new_voters,
                joint_membership_log_id: view.membership_log_id,
            },
            Err(reason) => ReconcileAction::Anomaly(format!(
                "refusing automatic finalization of unexpected joint config: {reason}"
            )),
        },
        1 => {
            let voters = &view.voter_configs[0];
            if view.leader.is_some_and(|l| !voters.contains(&l)) {
                return ReconcileAction::HandoffLeader {
                    target_voters: voters.clone(),
                };
            }
            for node_id in view.pending_removals() {
                match classify_remove(view, node_id) {
                    RemoveAction::FinalizeLearnerRemoval { membership_log_id } => {
                        return ReconcileAction::FinalizeLearnerRemoval {
                            node_id,
                            membership_log_id,
                        };
                    }
                    RemoveAction::Reject(reason) | RemoveAction::Busy(reason) => {
                        return ReconcileAction::Anomaly(reason);
                    }
                    RemoveAction::AlreadyRemoved | RemoveAction::RemoveCatalogAndLearner => {}
                }
            }
            ReconcileAction::None
        }
        other => ReconcileAction::Anomaly(format!(
            "unexpected applied Raft voter configuration count: {other}"
        )),
    }
}

impl OpenRaftVoterHandle {
    /// Reads a consistent applied membership view after confirming quorum leadership and a settled
    /// applied log (`last_applied == committed == logical_tail`) whose effective Raft metrics
    /// membership agrees with the applied `CpStoreInner` state.
    pub(crate) fn settled_member_view(&self) -> Result<AppliedMemberView, ControlPlaneError> {
        let term = self.require_leader_with_quorum(self.clock.now())?;
        let applied_log_id = self.ensure_applied_settled(term)?;
        let metrics = self.raft_metrics();
        let state = self.store.inner.read();
        if state.last_applied_log != Some(applied_log_id) {
            return Err(ControlPlaneError::QuorumUnavailable(
                "applied catalog moved while reading membership view; retry".into(),
            ));
        }
        let applied_mem = state.last_membership.membership();
        let metrics_mem = metrics.membership_config.membership();
        if metrics.membership_config.log_id() != state.last_membership.log_id()
            || metrics_mem.get_joint_config() != applied_mem.get_joint_config()
        {
            return Err(ControlPlaneError::QuorumUnavailable(
                "Raft effective membership differs from applied membership; retry".into(),
            ));
        }
        Ok(AppliedMemberView {
            term,
            applied_log_id,
            membership_log_id: *state.last_membership.log_id(),
            voter_configs: applied_mem.get_joint_config().clone(),
            all_members: applied_mem.nodes().map(|(&id, _)| id).collect(),
            learners: applied_mem.non_write_voter_ids().collect(),
            storage_nodes: state.catalog.storage_nodes.keys().copied().collect(),
            draining_nodes: state.catalog.draining_nodes.clone(),
            removed_nodes: state.catalog.removed_nodes.clone(),
            has_expansion: state.catalog.expansion.is_some(),
            catalog_version: state.catalog.catalog_version,
            referenced_nodes: collect_referenced_nodes(&state.catalog),
            leader: metrics.current_leader,
        })
    }

    fn execute_change_membership_if(
        &self,
        members: impl Into<openraft::ChangeMembers<u64, BasicNode>>,
        retain: bool,
        preconditions: Vec<openraft::raft::Precondition<CpTypeConfig>>,
        timeout: Duration,
        call: Option<&AdminCall>,
    ) -> Result<(), ControlPlaneError> {
        let change: openraft::ChangeMembers<u64, BasicNode> = members.into();
        let raft = self.raft.clone();
        let call = call.cloned();
        let res = self.executor.run_sync(async move {
            // Check after queuing on the Raft executor. Once submitted, keep
            // the gates and the original timeout across both consensus steps.
            if call.as_ref().is_some_and(AdminCall::expired) {
                return Err(ControlPlaneError::QuorumUnavailable(
                    "peer RPC deadline exceeded".into(),
                ));
            }
            Ok(tokio::time::timeout(
                timeout,
                raft.change_membership_if(change, retain, preconditions),
            )
            .await)
        })??;
        match res {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(RaftError::APIError(ClientWriteError::ForwardToLeader(fwd)))) => {
                Err(ControlPlaneError::NotLeader {
                    leader_hint: fwd.leader_id.map(NodeId),
                })
            }
            Ok(Err(RaftError::APIError(ClientWriteError::PreconditionFailed(pf)))) => {
                Err(ControlPlaneError::InvalidMutation(format!(
                    "membership change precondition failed: {pf}"
                )))
            }
            Ok(Err(other)) => Err(ControlPlaneError::QuorumUnavailable(other.to_string())),
            Err(_) => Err(ControlPlaneError::QuorumUnavailable(
                "Raft membership change timed out".into(),
            )),
        }
    }

    /// A forwarding storage peer can lag the mutation reply. Its applied log must
    /// cover this exact uniform membership and an entry of the new leader's term.
    pub(super) fn relocated_leader(
        metrics: &RaftMetrics<CpTypeConfig>,
        target_voters: &BTreeSet<u64>,
        membership_log_id: CpLogId,
    ) -> Option<u64> {
        let leader = metrics.current_leader?;
        let membership = &metrics.membership_config;
        (*membership.log_id() == Some(membership_log_id)
            && membership.membership().get_joint_config() == std::slice::from_ref(target_voters)
            && metrics.last_applied?.index >= membership_log_id.index
            && target_voters.contains(&leader)
            && applied_by(metrics.last_applied, metrics.current_term, NodeId(leader)))
        .then_some(leader)
    }

    pub(super) fn wait_for_relocated_leader(
        &self,
        target_voters: BTreeSet<u64>,
        membership_log_id: CpLogId,
    ) -> Option<u64> {
        let raft = self.raft.clone();
        let deadline = Instant::now() + Duration::from_secs(5);
        self.executor
            .run_sync(async move {
                let remaining = deadline.checked_duration_since(Instant::now())?;
                let metrics = raft
                    .wait(Some(remaining))
                    .metrics(
                        |m| Self::relocated_leader(m, &target_voters, membership_log_id).is_some(),
                        "leadership transferred and committed in relocated voter set",
                    )
                    .await
                    .ok()?;
                if Instant::now() > deadline {
                    return None;
                }
                metrics.current_leader
            })
            .ok()?
    }

    /// Trigger the transfer under the membership gate. Only a confirmed leader
    /// may be reported as completed. Storage ingresses can observe it themselves.
    fn handoff_leadership_to_voters(
        &self,
        target_voters: &BTreeSet<u64>,
        membership_log_id: Option<CpLogId>,
        observe_here: bool,
    ) -> Option<u64> {
        let metrics = self.raft_metrics();
        if let Some(leader) = metrics.current_leader {
            if target_voters.contains(&leader) {
                if leader == self.voter_id.0 {
                    return self.ensure_linearizable_leader().ok().map(|_| leader);
                }
                return applied_by(metrics.last_applied, metrics.current_term, NodeId(leader))
                    .then_some(leader);
            }
        }
        if metrics.state != ServerState::Leader || metrics.current_leader != Some(self.voter_id.0) {
            return None;
        }
        let raft = self.raft.clone();
        let me = self.voter_id.0;
        let voters_after = target_voters.clone();
        let triggered = self
            .executor
            .run_sync(async move {
                let m = raft.metrics().borrow_watched().clone();
                if m.state != ServerState::Leader {
                    return false;
                }
                let target = m
                    .replication
                    .as_ref()
                    .and_then(|rep| {
                        rep.iter()
                            .filter(|(&id, _)| id != me && voters_after.contains(&id))
                            .max_by_key(|(&id, matched)| {
                                (matched.map(|log| log.index), std::cmp::Reverse(id))
                            })
                            .map(|(&id, _)| id)
                    })
                    .or_else(|| voters_after.iter().copied().find(|&id| id != me));
                let Some(target) = target else {
                    return false;
                };
                raft.trigger().transfer_leader(target).await.is_ok()
            })
            .unwrap_or(false);
        if !triggered || !observe_here {
            return None;
        }
        self.wait_for_relocated_leader(target_voters.clone(), membership_log_id?)
    }

    /// Executes an M1 voter relocation (`old_voter -> new_voter`) under the §3.1 lock order,
    /// resuming legal joint consensus `[A, B] -> B` and separating config completion from
    /// leadership handoff.
    pub(crate) fn execute_relocate_voter(
        &self,
        old_voter: u64,
        new_voter: u64,
        precondition: Option<&RelocatePrecondition>,
        call: Option<&AdminCall>,
    ) -> Result<serde_json::Value, ControlPlaneError> {
        let expired = || ControlPlaneError::QuorumUnavailable("peer RPC deadline exceeded".into());
        let _permit = self.try_acquire_proposal_permit()?;
        let _member_ops = match call {
            Some(call) => self
                .member_ops_gate
                .try_lock_until(call.deadline)
                .ok_or_else(expired)?,
            None => self.member_ops_gate.lock(),
        };
        if call.is_some_and(AdminCall::expired) {
            return Err(expired());
        }
        let view = self.settled_member_view()?;
        let expected_leader = openraft::impls::leader_id_adv::LeaderId {
            term: view.term,
            node_id: self.voter_id.0,
        };
        let (target_voters, already_satisfied) =
            match classify_relocate(&view, old_voter, new_voter, precondition) {
                RelocateAction::StartFresh { target } => {
                    let _version_gate = self.version_gate.lock();
                    self.check_join_under_version_gate(NodeId(new_voter))
                        .map_err(|msg| {
                            if msg.contains("cluster version")
                                || msg.contains("applied its whole log")
                            {
                                ControlPlaneError::InvalidMutation(msg)
                            } else {
                                ControlPlaneError::QuorumUnavailable(msg)
                            }
                        })?;
                    let preconditions = vec![
                        openraft::raft::Precondition::CommittedLeaderId {
                            committed_leader_id: expected_leader,
                        },
                        openraft::raft::Precondition::LastMembershipLogId {
                            last_membership_log_id: view.membership_log_id,
                        },
                        openraft::raft::Precondition::LastLogId {
                            last_log_id: Some(view.applied_log_id),
                        },
                    ];
                    self.execute_change_membership_if(
                        target.clone(),
                        true,
                        preconditions,
                        Duration::from_secs(10),
                        call,
                    )?;
                    (target, false)
                }
                RelocateAction::FinalizeJoint {
                    target,
                    joint_membership_log_id,
                } => {
                    let preconditions = vec![
                        openraft::raft::Precondition::CommittedLeaderId {
                            committed_leader_id: expected_leader,
                        },
                        openraft::raft::Precondition::LastMembershipLogId {
                            last_membership_log_id: joint_membership_log_id,
                        },
                    ];
                    self.execute_change_membership_if(
                        target.clone(),
                        true,
                        preconditions,
                        Duration::from_secs(10),
                        call,
                    )?;
                    (target, false)
                }
                RelocateAction::AlreadySatisfied { target } => (target, true),
                RelocateAction::Busy(msg) => return Err(ControlPlaneError::QuorumUnavailable(msg)),
                RelocateAction::Conflict(msg) => {
                    return Err(ControlPlaneError::InvalidMutation(msg))
                }
            };

        // Verify completion from applied state (never from cached voter union).
        let (applied_voter_configs, membership_log_id, members, learners) = {
            let state = self.store.inner.read();
            let mem = state.last_membership.membership();
            let cfgs = mem.get_joint_config();
            if cfgs.len() != 1 || cfgs[0] != target_voters {
                return Err(ControlPlaneError::QuorumUnavailable(format!(
                    "voter relocation did not yet apply single target config {target_voters:?} (applied={cfgs:?}); retry"
                )));
            }
            (
                cfgs.iter()
                    .map(|c| c.iter().copied().collect::<Vec<_>>())
                    .collect::<Vec<_>>(),
                *state.last_membership.log_id(),
                mem.voter_ids().collect::<Vec<_>>(),
                mem.non_write_voter_ids().collect::<Vec<_>>(),
            )
        };

        // A storage ingress follows Raft itself. Do not hold a control worker,
        // proposal admission and member_ops_gate through its five-second wait
        // inside a four-second RPC. Gateways have no local Raft observer.
        let observe_here = call.is_none_or(|c| c.sender == GATEWAY_SENDER_ID);
        let confirmed =
            self.handoff_leadership_to_voters(&target_voters, membership_log_id, observe_here);
        let handoff_status = if confirmed.is_some() {
            "completed"
        } else {
            "pending"
        };
        let leader = confirmed.or_else(|| self.raft_metrics().current_leader);
        tracing::info!(
            old_voter,
            new_voter,
            already_satisfied,
            handoff_status,
            ?leader,
            voters = ?target_voters,
            "relocated Raft voter role"
        );
        Ok(serde_json::json!({
            "old_voter": old_voter,
            "new_voter": new_voter,
            "config_completed": true,
            "handoff_status": handoff_status,
            "already_satisfied": already_satisfied,
            "leader": leader,
            "membership_log_id": membership_log_id,
            "applied_voter_configs": applied_voter_configs,
            "members": members,
            "learners": learners,
        }))
    }

    /// Executes an M2 storage-node removal under the §3.1 lock order, resuming tombstoned learner
    /// cleanup and remaining idempotent with zero extra log writes once removed.
    pub(crate) fn execute_remove_node(
        &self,
        node_id: u64,
    ) -> Result<serde_json::Value, ControlPlaneError> {
        let permit = self.try_acquire_proposal_permit()?;
        let _member_ops = self.member_ops_gate.lock();
        let view = self.settled_member_view()?;
        match classify_remove(&view, node_id) {
            RemoveAction::RemoveCatalogAndLearner => {
                // Enforce strict founding metadata majority BEFORE proposing RemoveStorageNode
                // (§3.3). Tombstone resume (`FinalizeLearnerRemoval`) intentionally skips this
                // pre-removal step so it never depends on an already-retired node.
                let (active_founding, remaining_founding) = check_founding_metadata_majority(
                    &self.founding_peers,
                    &view.storage_nodes,
                    node_id,
                )
                .map_err(ControlPlaneError::InvalidMutation)?;
                if self.founding_peers.contains(&node_id) {
                    let hook = self.metadata_reconcile_hook.read().clone();
                    if let Some(reconcile) = hook {
                        reconcile(&active_founding, &remaining_founding, node_id)?;
                    }
                }
                let reply = self.propose_if_with_permit(
                    &permit,
                    view.term,
                    view.applied_log_id,
                    CpRequest::RemoveStorageNode { node_id },
                )?;
                let _catalog_version = match reply {
                    CpResponse::CatalogVersion(v) => v,
                    CpResponse::Rejected(reason) => {
                        return Err(ControlPlaneError::InvalidMutation(reason))
                    }
                    other => {
                        return Err(ControlPlaneError::Internal(format!(
                            "unexpected RemoveStorageNode response: {other:?}"
                        )))
                    }
                };
                // Re-read settled applied state and remove the learner if still in Raft membership.
                let after_catalog = self.settled_member_view()?;
                if let RemoveAction::FinalizeLearnerRemoval { membership_log_id } =
                    classify_remove(&after_catalog, node_id)
                {
                    let expected_leader = openraft::impls::leader_id_adv::LeaderId {
                        term: after_catalog.term,
                        node_id: self.voter_id.0,
                    };
                    let preconditions = vec![
                        openraft::raft::Precondition::CommittedLeaderId {
                            committed_leader_id: expected_leader,
                        },
                        openraft::raft::Precondition::LastMembershipLogId {
                            last_membership_log_id: membership_log_id,
                        },
                    ];
                    self.execute_change_membership_if(
                        openraft::ChangeMembers::RemoveNodes(BTreeSet::from([node_id])),
                        false,
                        preconditions,
                        Duration::from_secs(8),
                        None,
                    )?;
                }
            }
            RemoveAction::FinalizeLearnerRemoval { membership_log_id } => {
                let expected_leader = openraft::impls::leader_id_adv::LeaderId {
                    term: view.term,
                    node_id: self.voter_id.0,
                };
                let preconditions = vec![
                    openraft::raft::Precondition::CommittedLeaderId {
                        committed_leader_id: expected_leader,
                    },
                    openraft::raft::Precondition::LastMembershipLogId {
                        last_membership_log_id: membership_log_id,
                    },
                ];
                self.execute_change_membership_if(
                    openraft::ChangeMembers::RemoveNodes(BTreeSet::from([node_id])),
                    false,
                    preconditions,
                    Duration::from_secs(8),
                    None,
                )?;
            }
            RemoveAction::AlreadyRemoved => {}
            RemoveAction::Busy(msg) => return Err(ControlPlaneError::QuorumUnavailable(msg)),
            RemoveAction::Reject(msg) => return Err(ControlPlaneError::InvalidMutation(msg)),
        }

        // Verify post-condition on applied state: absent from storage_nodes, present in
        // removed_nodes, absent from Raft membership, and unreferenced.
        let state = self.store.inner.read();
        let mem = state.last_membership.membership();
        let still_in_raft = mem.nodes().any(|(&id, _)| id == node_id);
        let still_referenced = collect_referenced_nodes(&state.catalog).contains(&node_id);
        if state.catalog.storage_nodes.contains_key(&node_id)
            || !state.catalog.removed_nodes.contains(&node_id)
            || still_in_raft
            || still_referenced
        {
            return Err(ControlPlaneError::QuorumUnavailable(format!(
                "removal post-check for node {node_id} not yet converged in applied state; retry"
            )));
        }
        Ok(serde_json::json!({
            "node_id": node_id,
            "removed": true,
            "catalog_version": state.catalog.catalog_version,
            "storage_nodes": state.catalog.storage_nodes.keys().copied().collect::<Vec<_>>(),
            "removed_nodes": state.catalog.removed_nodes.iter().copied().collect::<Vec<_>>(),
            "members": mem.voter_ids().collect::<Vec<_>>(),
            "learners": mem.non_write_voter_ids().collect::<Vec<_>>(),
        }))
    }

    /// Fast-path check from applied state: returns true only if joint consensus, leadership
    /// handoff off a departing learner, or a tombstoned Raft learner requires reconciliation.
    fn has_pending_membership_work(&self) -> bool {
        if !self.is_raft_leader() {
            return false;
        }
        let metrics = self.raft_metrics();
        let state = self.store.inner.read();
        let mem = state.last_membership.membership();
        let cfgs = mem.get_joint_config();
        if cfgs.len() != 1 {
            return true;
        }
        if metrics
            .current_leader
            .is_some_and(|l| !cfgs[0].contains(&l))
        {
            return true;
        }
        let all_members: BTreeSet<u64> = mem.nodes().map(|(&id, _)| id).collect();
        state
            .catalog
            .removed_nodes
            .iter()
            .any(|id| all_members.contains(id))
    }

    /// Single-flight, bounded background membership reconciler.
    /// Does zero Raft writes on the fast path when no membership work is pending.
    pub(crate) fn reconcile_membership_once(&self) -> Result<bool, String> {
        if !self.has_pending_membership_work() {
            return Ok(false);
        }
        let Ok(_permit) = self.try_acquire_proposal_permit() else {
            return Ok(false);
        };
        let Some(_member_ops) = self.member_ops_gate.try_lock() else {
            return Ok(false);
        };
        let view = self.settled_member_view().map_err(|e| e.to_string())?;
        let expected_leader = openraft::impls::leader_id_adv::LeaderId {
            term: view.term,
            node_id: self.voter_id.0,
        };
        match classify_reconcile(&view) {
            ReconcileAction::None => Ok(false),
            ReconcileAction::FinalizeJoint {
                target,
                joint_membership_log_id,
            } => {
                let preconditions = vec![
                    openraft::raft::Precondition::CommittedLeaderId {
                        committed_leader_id: expected_leader,
                    },
                    openraft::raft::Precondition::LastMembershipLogId {
                        last_membership_log_id: joint_membership_log_id,
                    },
                ];
                self.execute_change_membership_if(
                    target.clone(),
                    true,
                    preconditions,
                    Duration::from_secs(6),
                    None,
                )
                .map_err(|e| e.to_string())?;
                tracing::info!(voters = ?target, "background reconciler finalized joint consensus");
                Ok(true)
            }
            ReconcileAction::HandoffLeader { target_voters } => {
                let confirmed = self
                    .handoff_leadership_to_voters(&target_voters, view.membership_log_id, true)
                    .is_some();
                tracing::info!(
                    handoff_status = if confirmed { "completed" } else { "pending" },
                    voters = ?target_voters,
                    "background reconciler attempted leadership handoff off departing learner"
                );
                Ok(confirmed)
            }
            ReconcileAction::FinalizeLearnerRemoval {
                node_id,
                membership_log_id,
            } => {
                let preconditions = vec![
                    openraft::raft::Precondition::CommittedLeaderId {
                        committed_leader_id: expected_leader,
                    },
                    openraft::raft::Precondition::LastMembershipLogId {
                        last_membership_log_id: membership_log_id,
                    },
                ];
                self.execute_change_membership_if(
                    openraft::ChangeMembers::RemoveNodes(BTreeSet::from([node_id])),
                    false,
                    preconditions,
                    Duration::from_secs(6),
                    None,
                )
                .map_err(|e| e.to_string())?;
                tracing::info!(
                    node_id,
                    "background reconciler removed tombstoned learner from Raft membership"
                );
                Ok(true)
            }
            ReconcileAction::Anomaly(reason) => {
                tracing::warn!(%reason, "membership reconciler paused on anomalous state");
                Err(reason)
            }
        }
    }
}

impl socket::SocketControlPlane {
    /// Runs at most one bounded background membership reconciliation step on the leader.
    pub(crate) fn reconcile_membership_once(&self) -> Result<bool, String> {
        let changed = self.voter.reconcile_membership_once()?;
        if changed {
            self.routing_cache.expire();
        }
        Ok(changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lid(term: u64, index: u64) -> CpLogId {
        CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId { term, node_id: 1 },
            index,
        )
    }

    fn base_view() -> AppliedMemberView {
        AppliedMemberView {
            term: 2,
            applied_log_id: lid(2, 20),
            membership_log_id: Some(lid(1, 5)),
            voter_configs: vec![BTreeSet::from([1, 2, 3])],
            all_members: BTreeSet::from([1, 2, 3, 4]),
            learners: BTreeSet::from([4]),
            storage_nodes: BTreeSet::from([1, 2, 3, 4]),
            draining_nodes: BTreeSet::new(),
            removed_nodes: BTreeSet::new(),
            has_expansion: false,
            catalog_version: 10,
            referenced_nodes: BTreeSet::from([1, 2, 3]),
            leader: Some(1),
        }
    }

    #[test]
    fn m1_classifier_handles_fresh_joint_idempotent_aba_conflict_and_malformed_joint() {
        let view = base_view();
        let tok = RelocatePrecondition {
            expected_membership_log_id: Some(lid(1, 5)),
            expected_voters: BTreeSet::from([1, 2, 3]),
        };

        // 1) Single A with matching M0 -> StartFresh(B).
        assert_eq!(
            classify_relocate(&view, 1, 4, Some(&tok)),
            RelocateAction::StartFresh {
                target: BTreeSet::from([2, 3, 4])
            }
        );

        // 2) Joint [A, B]: same direction resumes finalization even if learner 4 is now a joint
        //    voter (no longer in learners) and even if node 4 was later marked draining.
        let mut joint = base_view();
        joint.membership_log_id = Some(lid(2, 21));
        joint.voter_configs = vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([2, 3, 4])];
        joint.learners = BTreeSet::new();
        joint.draining_nodes.insert(4);
        assert_eq!(
            classify_relocate(&joint, 1, 4, Some(&tok)),
            RelocateAction::FinalizeJoint {
                target: BTreeSet::from([2, 3, 4]),
                joint_membership_log_id: Some(lid(2, 21)),
            }
        );
        // Conflicting direction while in joint -> Busy.
        assert!(matches!(
            classify_relocate(&joint, 2, 4, None),
            RelocateAction::Busy(_)
        ));
        // Background reconciler prioritizes finalizing legal joint config.
        assert_eq!(
            classify_reconcile(&joint),
            ReconcileAction::FinalizeJoint {
                target: BTreeSet::from([2, 3, 4]),
                joint_membership_log_id: Some(lid(2, 21)),
            }
        );

        // 3) Single B (already satisfied): no new write.
        let mut done = base_view();
        done.membership_log_id = Some(lid(2, 22));
        done.voter_configs = vec![BTreeSet::from([2, 3, 4])];
        done.learners = BTreeSet::from([1]);
        assert_eq!(
            classify_relocate(&done, 1, 4, Some(&tok)),
            RelocateAction::AlreadySatisfied {
                target: BTreeSet::from([2, 3, 4])
            }
        );
        // Retained learner 1 still leading -> reconciler schedules HandoffLeader.
        assert!(done.pending_handoff());
        assert_eq!(
            classify_reconcile(&done),
            ReconcileAction::HandoffLeader {
                target_voters: BTreeSet::from([2, 3, 4])
            }
        );

        // 4) ABA protection: A -> B -> A advanced membership_log_id to (3, 40) != M0 (1, 5).
        //    Delayed request carrying old token MUST be rejected as Conflict.
        let mut aba = base_view();
        aba.membership_log_id = Some(lid(3, 40));
        assert!(matches!(
            classify_relocate(&aba, 1, 4, Some(&tok)),
            RelocateAction::Conflict(ref m) if m.contains("stale voter relocation precondition")
        ));

        // 5) Malformed joint shape (differs by 2 voters) is refused automatically.
        let mut bad_joint = base_view();
        bad_joint.voter_configs = vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([3, 4, 5])];
        assert!(matches!(
            classify_relocate(&bad_joint, 1, 4, None),
            RelocateAction::Conflict(_)
        ));
        assert!(matches!(
            classify_reconcile(&bad_joint),
            ReconcileAction::Anomaly(_)
        ));
    }

    #[test]
    fn m2_classifier_handles_active_tombstone_resume_idempotent_and_anomalies() {
        // 1) Active drained non-voter node 4 with zero references -> RemoveCatalogAndLearner.
        let mut active = base_view();
        active.draining_nodes.insert(4);
        assert_eq!(
            classify_remove(&active, 4),
            RemoveAction::RemoveCatalogAndLearner
        );

        // 2) Tombstone exists, removed from storage_nodes, still a Raft learner -> FinalizeLearnerRemoval
        //    (does NOT require node 4 to remain in draining_nodes or online).
        let mut tomb = base_view();
        tomb.storage_nodes.remove(&4);
        tomb.removed_nodes.insert(4);
        assert_eq!(tomb.pending_removals(), vec![4]);
        assert_eq!(
            classify_remove(&tomb, 4),
            RemoveAction::FinalizeLearnerRemoval {
                membership_log_id: Some(lid(1, 5))
            }
        );
        assert_eq!(
            classify_reconcile(&tomb),
            ReconcileAction::FinalizeLearnerRemoval {
                node_id: 4,
                membership_log_id: Some(lid(1, 5))
            }
        );

        // 3) Tombstone exists and no longer in Raft membership -> AlreadyRemoved (idempotent).
        let mut clean = tomb.clone();
        clean.all_members.remove(&4);
        clean.learners.remove(&4);
        assert_eq!(classify_remove(&clean, 4), RemoveAction::AlreadyRemoved);
        assert_eq!(classify_reconcile(&clean), ReconcileAction::None);

        // 4) Unregistered joining learner (not in storage_nodes, not in removed_nodes) -> Reject
        //    (never mistakenly cleaned up as M2 tombstone!).
        let mut joining = base_view();
        joining.all_members.insert(5);
        joining.learners.insert(5);
        assert!(matches!(
            classify_remove(&joining, 5),
            RemoveAction::Reject(_)
        ));
        assert_eq!(classify_reconcile(&joining), ReconcileAction::None);

        // 5) Contradiction (node in both storage_nodes and removed_nodes) -> Reject, never guess.
        let mut corrupt = base_view();
        corrupt.removed_nodes.insert(4);
        assert!(matches!(
            classify_remove(&corrupt, 4),
            RemoveAction::Reject(_)
        ));
        assert!(matches!(
            classify_reconcile(&corrupt),
            ReconcileAction::Anomaly(_)
        ));
    }

    #[test]
    fn forwarded_relocation_releases_the_worker_with_a_confirmed_config_and_pending_handoff() {
        let nodes = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster = OpenRaftCluster::bootstrap_with_sim_clock(
            Arc::new(SimClock::new(1_000_000_000)),
            &nodes,
            2,
            &specs,
        )
        .unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        let old = leader.voter_id.0;
        let before_join = leader
            .settled_member_view()
            .unwrap()
            .membership_log_id
            .unwrap();
        let raft = leader.raft.clone();
        leader
            .executor
            .run_sync(async move {
                raft.add_learner(
                    4,
                    BasicNode {
                        addr: "inmem://cp-learner-4".into(),
                    },
                    false,
                )
                .await
                .unwrap();
            })
            .unwrap();
        let view = leader.settled_member_view().unwrap();
        let token = RelocatePrecondition {
            expected_membership_log_id: view.membership_log_id,
            expected_voters: view.voter_configs[0].clone(),
        };
        // Adding 4 changed only the generation. The same voter set and a
        // current-term entry alone must not confirm a different membership.
        assert_eq!(
            leader.wait_for_relocated_leader(
                token.expected_voters.clone(),
                view.membership_log_id.unwrap(),
            ),
            Some(old)
        );
        assert_eq!(
            OpenRaftVoterHandle::relocated_leader(
                &leader.raft_metrics(),
                &token.expected_voters,
                before_join,
            ),
            None
        );
        let retained: Vec<_> = token
            .expected_voters
            .iter()
            .copied()
            .filter(|&v| v != old)
            .collect();
        let relocate =
            |call: &AdminCall| leader.execute_relocate_voter(old, 4, Some(&token), Some(call));
        let new_call = || {
            AdminCall::new(
                retained[0],
                Instant::now(),
                crate::peer_rpc::StreamCancel::new(),
            )
        };

        // Neither a missing build announcement nor an abandoned RPC may start
        // joint consensus, even with a valid generation and an enrolled learner.
        assert!(matches!(
            relocate(&new_call()),
            Err(ControlPlaneError::InvalidMutation(msg)) if msg.contains("cluster version")
        ));
        leader.record_build(NodeId(4), leader.build_report());
        let cancel = crate::peer_rpc::StreamCancel::new();
        cancel.trigger();
        assert!(matches!(
            relocate(&AdminCall::new(retained[0], Instant::now(), cancel)),
            Err(ControlPlaneError::QuorumUnavailable(_))
        ));
        assert_eq!(leader.settled_applied_log_id(), Some(view.applied_log_id));

        // Both retained voters can acknowledge the two entries from the old
        // leader. They cannot elect a successor across this partition without 4.
        cluster
            .network_hub()
            .block_symmetric(retained[0], retained[1]);
        let call = new_call();
        let receipt = relocate(&call).unwrap();
        assert!(!call.expired(), "handoff observation consumed RPC 36");
        assert_eq!(receipt["config_completed"], true);
        assert_eq!(receipt["handoff_status"], "pending");
        assert_eq!(receipt["learners"], serde_json::json!([old]));
        assert_eq!(
            receipt["applied_voter_configs"],
            serde_json::json!([[retained[0], retained[1], 4]])
        );
        assert!(leader.member_ops_gate.try_lock().is_some());
        let state = leader.store.inner.read();
        assert_ne!(*state.last_membership.log_id(), view.membership_log_id);
        assert_eq!(
            receipt["membership_log_id"],
            serde_json::json!(state.last_membership.log_id())
        );
        drop(state);
        cluster.shutdown().unwrap();
    }

    #[test]
    fn background_reconciler_completes_tombstone_cleanup_without_touching_healthy_learners() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let clocks = [1, 2, 3]
            .into_iter()
            .map(|id| (NodeId(id), clock.clone() as Arc<dyn Clock>))
            .collect();
        let nodes = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster = OpenRaftCluster::bootstrap_three_voter(
            OpenRaftClusterConfig::default(),
            clocks,
            &nodes,
            2,
            &specs,
        )
        .unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        // Add learner 4 (to be removed) and learner 5 (a normal joining learner not yet in catalog).
        let raft = leader.raft.clone();
        leader
            .executor
            .run_sync(async move {
                raft.add_learner(
                    4,
                    BasicNode {
                        addr: "inmem://cp-learner-4".into(),
                    },
                    false,
                )
                .await
                .unwrap();
                raft.add_learner(
                    5,
                    BasicNode {
                        addr: "inmem://cp-learner-5".into(),
                    },
                    false,
                )
                .await
                .unwrap();
            })
            .unwrap();
        leader
            .propose(CpRequest::SetNodeDrain {
                node_id: 4,
                draining: true,
            })
            .unwrap();
        leader
            .propose(CpRequest::RemoveStorageNode { node_id: 4 })
            .unwrap();

        // Fast path detects pending removal for node 4; reconciler cleans up ONLY node 4 and
        // preserves joining learner 5 untouched.
        assert!(leader.reconcile_membership_once().unwrap());
        assert!(!leader.reconcile_membership_once().unwrap());
        let state = leader.store().inner.read();
        let learners: BTreeSet<u64> = state
            .last_membership
            .membership()
            .non_write_voter_ids()
            .collect();
        assert_eq!(learners, BTreeSet::from([5]));
        assert!(!state.catalog.storage_nodes.contains_key(&4));
        assert!(state.catalog.removed_nodes.contains(&4));
    }

    #[test]
    fn m2_remove_node_rejects_destroying_founding_metadata_majority() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let clocks = [1, 2, 3]
            .into_iter()
            .map(|id| (NodeId(id), clock.clone() as Arc<dyn Clock>))
            .collect();
        // 6 founding peers {1..=6} (strict metadata majority requires >= 4 active founding peers);
        // voters are {1, 2, 3}, learners are {4, 5, 6}. Empty tablet set so 4..=6 are unreferenced.
        let nodes = [
            NodeId(1),
            NodeId(2),
            NodeId(3),
            NodeId(4),
            NodeId(5),
            NodeId(6),
        ];
        // Place tablets only on voters {1, 2, 3} so founding learners {4, 5, 6} are unreferenced.
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster = OpenRaftCluster::bootstrap_three_voter(
            OpenRaftClusterConfig::default(),
            clocks,
            &nodes,
            2,
            &specs,
        )
        .unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        let raft = leader.raft.clone();
        leader
            .executor
            .run_sync(async move {
                for id in [4u64, 5u64, 6u64] {
                    raft.add_learner(
                        id,
                        BasicNode {
                            addr: format!("inmem://cp-learner-{id}"),
                        },
                        false,
                    )
                    .await
                    .unwrap();
                }
            })
            .unwrap();
        for id in [4u64, 5u64, 6u64] {
            leader
                .propose(CpRequest::SetNodeDrain {
                    node_id: id,
                    draining: true,
                })
                .unwrap();
        }

        // Removing 4 (5/6 founding remain) and 5 (4/6 founding remain) preserve strict majority.
        leader
            .execute_remove_node(4)
            .expect("removing 4 leaves 5/6 founding peers");
        leader
            .execute_remove_node(5)
            .expect("removing 5 leaves 4/6 founding peers");

        // Removing 6 leaves 3/6 founding peers (not > 3): must be rejected even though 3 storage
        // nodes would remain.
        let err = leader.execute_remove_node(6).expect_err(
            "must reject removing founding peer 6 when only 3/6 founding peers would remain",
        );
        assert!(
            matches!(err, ControlPlaneError::InvalidMutation(_)),
            "expected InvalidMutation for founding metadata majority violation, got {err:?}"
        );
    }
}

// SPDX-License-Identifier: Apache-2.0
//! The cluster version in the replicated catalog (TLA+ `ClusterVersion`,
//! `docs/design-proposals/rolling-upgrades.md`).
//!
//! - **Raise**: the leader proposes the next version once its own build and every storage node
//!   and Raft member, learners included, announced a build that runs it (`ProposeRaise`). The
//!   entry names the nodes it checked and takes effect only if they include every current one,
//!   so a member that joined meanwhile cannot be left behind.
//! - **Join**: a storage node becomes a Raft learner only if it announced a build that runs the
//!   version in force, checked by a leader that applied its whole log; the leader raises nothing
//!   between the check and the membership change (`ProposeJoin`).
//! - **Barriers**: a build never applies an entry, installs a snapshot or opens a voter image at
//!   a cluster version it cannot run (`Apply`, `InstallSnapshot`, `Start`). It records why and
//!   stops, and the process exits; it never skips an entry, which would fork the state machine.

use super::*;
use crate::version::{supports_a1_quota_ledger, BuildReport, A1_QUOTA_CLUSTER_VERSION};

pub(super) fn first_cluster_version() -> u16 {
    FIRST_CLUSTER_VERSION
}

/// Reads only the cluster version of serialized state that holds a catalog (a voter image or a
/// snapshot), ignoring every other field, so state written at a cluster version this build
/// cannot run is refused with that reason instead of a parse error.
pub(super) fn probe_cluster_version(bytes: &[u8]) -> io::Result<u16> {
    #[derive(Deserialize)]
    struct Catalog {
        #[serde(default = "first_cluster_version")]
        cluster_version: u16,
    }
    #[derive(Deserialize)]
    struct Holder {
        catalog: Catalog,
    }
    Ok(serde_json::from_slice::<Holder>(bytes)?
        .catalog
        .cluster_version)
}

impl CpReplicatedCatalog {
    /// Applies one committed entry. `members` are the Raft voters and learners at its position
    /// in the log; `voters` are the active Raft voters at that position.
    #[cfg(test)]
    pub(crate) fn apply_entry(
        &mut self,
        req: CpRequest,
        members: &BTreeSet<u64>,
        voters: &BTreeSet<u64>,
    ) -> CpResponse {
        self.apply_entry_with_tracker(req, members, voters, None, None)
    }

    pub(super) fn apply_entry_with_tracker(
        &mut self,
        req: CpRequest,
        members: &BTreeSet<u64>,
        voters: &BTreeSet<u64>,
        log_id: Option<CpLogId>,
        tracker: Option<&mut PlacementPlanTracker>,
    ) -> CpResponse {
        match req {
            CpRequest::RaiseClusterVersion { version, checked } => {
                self.committed_client_mutations = self.committed_client_mutations.saturating_add(1);
                match self.raise_refusal(version, &checked, members) {
                    Some(reason) => CpResponse::Rejected(reason),
                    None => {
                        self.cluster_version = version;
                        self.catalog_version = self.catalog_version.saturating_add(1);
                        CpResponse::CatalogVersion(self.catalog_version)
                    }
                }
            }
            CpRequest::RemoveStorageNode { node_id } => {
                self.committed_client_mutations = self.committed_client_mutations.saturating_add(1);
                self.remove_storage_node(node_id, voters)
            }
            CpRequest::QuotaLedgerOp(cmd) => {
                self.committed_client_mutations = self.committed_client_mutations.saturating_add(1);
                quota_ledger::apply_quota_ledger_command(self, cmd)
            }
            req => self.apply_request_with_tracker(req, log_id, tracker),
        }
    }

    /// The cluster version in force once `req` applies.
    pub(super) fn cluster_version_after(&self, req: &CpRequest, members: &BTreeSet<u64>) -> u16 {
        match req {
            CpRequest::RaiseClusterVersion { version, checked }
                if self.raise_refusal(*version, checked, members).is_none() =>
            {
                *version
            }
            _ => self.cluster_version,
        }
    }

    /// Storage nodes and Raft members, learners included: every process whose build must run
    /// a cluster version before it is raised.
    fn version_participants(&self, members: &BTreeSet<u64>) -> BTreeSet<u64> {
        self.storage_nodes.keys().chain(members).copied().collect()
    }

    /// Why a raise to `version` that checked `checked` does not take effect, if it does not.
    fn raise_refusal(
        &self,
        version: u16,
        checked: &BTreeSet<u64>,
        members: &BTreeSet<u64>,
    ) -> Option<String> {
        if Some(version) != self.cluster_version.checked_add(1) {
            return Some(format!(
                "cluster version {} cannot be raised to {version}",
                self.cluster_version
            ));
        }
        let unchecked: Vec<u64> = self
            .version_participants(members)
            .difference(checked)
            .copied()
            .collect();
        (!unchecked.is_empty()).then(|| {
            format!("raise to cluster version {version} did not check nodes {unchecked:?}")
        })
    }
}

impl Default for CpRaftStore {
    fn default() -> Self {
        Self::with_versions(cluster_versions())
    }
}

impl CpRaftStore {
    /// A store of a build that runs `versions`.
    pub fn with_versions(versions: VersionRange) -> Self {
        Self {
            inner: Arc::default(),
            committed_mutations_atomic: Arc::default(),
            disk: None,
            versions,
            incompatible: Arc::default(),
        }
    }

    /// Set once this store refused to apply or install state at a cluster version beyond its
    /// build (TLA+ `stuck`); the process must stop and be started with a newer build.
    pub fn incompatibility(&self) -> Option<String> {
        self.incompatible.lock().clone()
    }

    /// Refuses state at a cluster version this build cannot run, before it becomes visible.
    pub(super) fn check_runs(&self, cluster_version: u16, what: &str) -> io::Result<()> {
        if self.versions.contains(cluster_version) {
            return Ok(());
        }
        let reason = format!(
            "{what} is at cluster version {cluster_version}, and this build runs cluster versions {}; start a build that runs cluster version {cluster_version}",
            self.versions
        );
        Err(self.stop_incompatible(reason))
    }

    /// Records why this build cannot go on and returns the error that stops Raft.
    pub(crate) fn stop_incompatible(&self, reason: String) -> io::Error {
        self.incompatible.lock().get_or_insert(reason.clone());
        io::Error::new(io::ErrorKind::Unsupported, reason)
    }
}

impl OpenRaftVoterHandle {
    /// Records that `node` announced itself running `build`.
    pub(crate) fn record_build(&self, node: NodeId, build: BuildReport) {
        self.presence.record_build(node, self.clock.now(), build);
    }

    /// What this process announces about its build.
    pub(crate) fn build_report(&self) -> BuildReport {
        BuildReport::new(self.store.versions)
    }

    /// The cluster version this voter has applied.
    pub fn cluster_version(&self) -> u16 {
        self.store.inner.read().catalog.cluster_version
    }

    /// Returns `true` once `cluster_version` has crossed the A1 quota ledger activation barrier.
    #[inline]
    pub fn is_a1_quota_active(&self) -> bool {
        supports_a1_quota_ledger(self.cluster_version())
    }

    /// Linearizable read of the committed A1 quota ledger on the current Raft leader.
    /// Used on startup, takeover, and background quota reconciliation so a node always sees
    /// committed allocations and pending transfers before opening writes.
    pub fn read_quota_ledger_linearizable(
        &self,
    ) -> Result<(u16, Option<quota_ledger::CpQuotaLedger>), ControlPlaneError> {
        self.require_leader_with_quorum(self.clock.now())?;
        let state = self.store.inner.read();
        Ok((
            state.catalog.cluster_version,
            state.catalog.quota_ledger.clone(),
        ))
    }

    /// Atomically proposes an A1 [`quota_ledger::QuotaLedgerCommand`] on the Raft leader.
    ///
    /// Enforces the cluster-version activation barrier BEFORE emitting the new `CpRequest` enum
    /// into the Raft log so v1 clusters never write unreadable entries. When merged with
    /// `member-backup-v2-20261222`, `self.propose(...)` acquires `backup_admission` outermost,
    /// preserving the `backup_admission -> member_ops_gate -> version_gate` lock order.
    pub fn propose_quota_ledger(
        &self,
        cmd: quota_ledger::QuotaLedgerCommand,
    ) -> Result<quota_ledger::QuotaLedgerReply, ControlPlaneError> {
        self.require_leader_with_quorum(self.clock.now())?;
        let version = self.cluster_version();
        if !supports_a1_quota_ledger(version) {
            return Err(ControlPlaneError::InvalidMutation(format!(
                "A1 quota ledger requires cluster version >= {A1_QUOTA_CLUSTER_VERSION} (current {version})"
            )));
        }
        match self.propose(CpRequest::QuotaLedgerOp(cmd))? {
            CpResponse::QuotaLedger(reply) => Ok(reply),
            CpResponse::Rejected(reason) => Err(ControlPlaneError::InvalidMutation(reason)),
            other => Err(ControlPlaneError::Internal(format!(
                "unexpected QuotaLedgerOp response: {other:?}"
            ))),
        }
    }

    /// TLA+ `ProposeRaise`: on the leader, raises the cluster version by one once this build and
    /// every storage node and Raft member, learners included, announced within failure detection
    /// a build that runs it. Returns the version it raised to.
    ///
    /// Lock order (§3.1): `backup_admission permit -> member_ops_gate -> version_gate -> state`.
    pub fn raise_cluster_version_if_ready(&self) -> Result<Option<u16>, ControlPlaneError> {
        if !self.is_raft_leader() {
            return Ok(None);
        }
        let Ok(permit) = self.try_acquire_proposal_permit() else {
            return Ok(None);
        };
        let Some(_member_ops) = self.member_ops_gate.try_lock() else {
            return Ok(None);
        };
        // A join in progress checked the version in force; raise on a later pass.
        let Some(_gate) = self.version_gate.try_lock() else {
            return Ok(None);
        };
        let (next, participants) = {
            let state = self.store.inner.read();
            let membership = state.last_membership.membership();
            if membership.get_joint_config().len() != 1 {
                return Ok(None);
            }
            let Some(next) = state.catalog.cluster_version.checked_add(1) else {
                return Ok(None);
            };
            let members: BTreeSet<u64> = membership.nodes().map(|(&id, _)| id).collect();
            // Defer version raise while any tombstoned node is still awaiting Raft learner cleanup.
            if state
                .catalog
                .removed_nodes
                .iter()
                .any(|id| members.contains(id))
            {
                return Ok(None);
            }
            (next, state.catalog.version_participants(&members))
        };
        if !self.store.versions.contains(next) || participants.is_empty() {
            return Ok(None);
        }
        if !participants
            .iter()
            .all(|&id| self.runs_cluster_version(NodeId(id), next))
        {
            return Ok(None);
        }
        self.propose_with_permit(
            &permit,
            CpRequest::RaiseClusterVersion {
                version: next,
                checked: participants,
            },
        )?;
        Ok(Some(next))
    }

    /// Whether `node` announced, within failure detection, a build that runs `version`.
    fn runs_cluster_version(&self, node: NodeId, version: u16) -> bool {
        let now = self.clock.now();
        self.presence
            .builds()
            .get(&node)
            .is_some_and(|(at, build)| {
                now.0.saturating_sub(at.0) <= self.lease_timing.t_detect_ns
                    && build.cluster_versions.contains(version)
            })
    }

    /// TLA+ `ProposeJoin`: runs `add`, which makes `node` a Raft learner, only if `node` may join.
    /// Raft cannot refuse a membership change once it is in the log, so this leader raises no
    /// cluster version until `add` returns.
    ///
    /// Acquires the full §3.1 lock order (`backup_admission -> member_ops_gate -> version_gate`).
    /// Callers that already hold `backup_admission` and `member_ops_gate` must acquire
    /// `version_gate` and call [`Self::check_join_under_version_gate`] directly instead of
    /// recursing into `join_learner`.
    #[cfg(test)]
    pub(crate) fn join_learner<T>(
        &self,
        node: NodeId,
        add: impl FnOnce() -> Result<T, String>,
    ) -> Result<T, String> {
        let _permit = self
            .try_acquire_proposal_permit()
            .map_err(|e| e.to_string())?;
        let _member_ops = self.member_ops_gate.lock();
        let _gate = self.version_gate.lock();
        self.check_join_under_version_gate(node)?;
        add()
    }

    /// Whether `node` may join while the caller already holds `version_gate`: it announced within
    /// failure detection a build that runs the cluster version in force, as seen by a leader that
    /// has applied its whole log.
    pub(crate) fn check_join_under_version_gate(&self, node: NodeId) -> Result<(), String> {
        let metrics = self.raft_metrics();
        if metrics.state != ServerState::Leader
            || metrics.last_applied.map(|id| id.index) != metrics.last_log_index
        {
            return Err("only a leader that applied its whole log checks a join".into());
        }
        let version = self.cluster_version();
        if self.runs_cluster_version(node, version) {
            Ok(())
        } else {
            Err(format!(
                "node {} has not announced a build that runs cluster version {version}",
                node.0
            ))
        }
    }

    #[cfg(test)]
    fn check_join(&self, node: NodeId) -> Result<(), String> {
        self.check_join_under_version_gate(node)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::version::peer_protocol;

    const NEXT: VersionRange = VersionRange { min: 1, max: 2 };
    const V1: VersionRange = VersionRange { min: 1, max: 1 };

    fn bootstrapped() -> CpReplicatedCatalog {
        let mut catalog = CpReplicatedCatalog::default();
        let tablet = |tablet_id, primary, secondary| SerTabletSpec {
            scope_group: 0,
            tablet_id,
            slot_start: (tablet_id as u16 - 1) * 2048,
            slot_end_inclusive: tablet_id as u16 * 2048 - 1,
            epoch: 1,
            primary,
            secondary: Some(secondary),
        };
        let response = catalog.apply_request(CpRequest::BootstrapCluster {
            storage_nodes: vec![1, 2, 3],
            shared_shuffle_k: 2,
            initial_tablets: vec![tablet(1, 1, 2), tablet(2, 2, 3)],
        });
        assert!(
            matches!(response, CpResponse::CatalogVersion(_)),
            "{response:?}"
        );
        catalog
    }

    fn log_id(index: u64) -> CpLogId {
        CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId {
                term: 1,
                node_id: 1,
            },
            index,
        )
    }

    fn raise(version: u16, checked: &[u64]) -> CpRequest {
        CpRequest::RaiseClusterVersion {
            version,
            checked: checked.iter().copied().collect(),
        }
    }

    #[test]
    fn a_raise_counts_every_storage_node_and_raft_member() {
        let mut catalog = bootstrapped();
        let members: BTreeSet<u64> = [1, 2, 3, 4].into();
        let voters: BTreeSet<u64> = [1, 2, 3].into();
        let rejected = |response: CpResponse| matches!(response, CpResponse::Rejected(_));
        assert!(rejected(catalog.apply_entry(
            raise(3, &[1, 2, 3, 4]),
            &members,
            &voters
        )));
        // Node 4 is a learner the leader did not check.
        assert!(rejected(catalog.apply_entry(
            raise(2, &[1, 2, 3]),
            &members,
            &voters
        )));
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::Batch(vec![raise(2, &[1, 2, 3, 4])]),
                &members,
                &voters
            ),
            CpResponse::Batch(responses) if rejected(responses[0].clone())
        ));
        assert_eq!(catalog.cluster_version, 1);
        let before = catalog.catalog_version;
        assert!(!rejected(catalog.apply_entry(
            raise(2, &[1, 2, 3, 4]),
            &members,
            &voters
        )));
        assert_eq!(
            (catalog.cluster_version, catalog.catalog_version),
            (2, before + 1)
        );
        assert!(rejected(catalog.apply_entry(
            raise(2, &[1, 2, 3, 4]),
            &members,
            &voters
        )));
    }

    #[test]
    fn remove_storage_node_enforces_non_voter_drain_and_empty_placement_guards() {
        let mut catalog = CpReplicatedCatalog::default();
        for spec in crate::runtime::build_uniform_shared_specs(4, 8).unwrap() {
            catalog
                .insert_tablet_spec(&SerTabletSpec::from(&spec))
                .unwrap();
        }
        let members: BTreeSet<u64> = [1, 2, 3, 4].into();
        let voters: BTreeSet<u64> = [1, 2, 3].into();

        // Removing an active voter fails closed even if drained.
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::SetNodeDrain {
                    node_id: 1,
                    draining: true,
                },
                &members,
                &voters
            ),
            CpResponse::CatalogVersion(_)
        ));
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::RemoveStorageNode { node_id: 1 },
                &members,
                &voters
            ),
            CpResponse::Rejected(ref msg) if msg.contains("voter")
        ));
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::SetNodeDrain {
                    node_id: 1,
                    draining: false,
                },
                &members,
                &voters
            ),
            CpResponse::CatalogVersion(_)
        ));

        // Removing non-voter node 4 before draining fails closed.
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::RemoveStorageNode { node_id: 4 },
                &members,
                &voters
            ),
            CpResponse::Rejected(ref msg) if msg.contains("drained")
        ));

        // Draining node 4 while it still holds tablets fails closed.
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::SetNodeDrain {
                    node_id: 4,
                    draining: true,
                },
                &members,
                &voters
            ),
            CpResponse::CatalogVersion(_)
        ));
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::RemoveStorageNode { node_id: 4 },
                &members,
                &voters
            ),
            CpResponse::Rejected(ref msg) if msg.contains("tablets")
        ));

        // Evacuate all tablets off node 4 onto {1, 2, 3}, leave a retained donor -> still refused.
        for t in catalog.tablets.values_mut() {
            if t.primary == 4 {
                t.primary = if t.secondary == Some(1) { 2 } else { 1 };
            }
            if t.secondary == Some(4) {
                t.secondary = Some(if t.primary == 3 { 2 } else { 3 });
            }
        }
        catalog
            .tablets
            .values_mut()
            .next()
            .unwrap()
            .retained_donors
            .insert(
                4,
                CpRetainedDonor {
                    node_id: 4,
                    max_donatable_seq: 1,
                    covered_time_bounds: None,
                    is_migration_source: false,
                    from_seq: 1,
                },
            );
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::RemoveStorageNode { node_id: 4 },
                &members,
                &voters
            ),
            CpResponse::Rejected(ref msg) if msg.contains("tablets")
        ));

        // Retire donor -> removal succeeds, records node 4 in `removed_nodes`, and leaves 3 nodes.
        catalog
            .tablets
            .values_mut()
            .next()
            .unwrap()
            .retained_donors
            .clear();
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::RemoveStorageNode { node_id: 4 },
                &members,
                &voters
            ),
            CpResponse::CatalogVersion(_)
        ));
        assert!(!catalog.storage_nodes.contains_key(&4));
        assert!(!catalog.draining_nodes.contains(&4));
        assert!(catalog.removed_nodes.contains(&4));

        // Removing below 3 storage nodes fails closed even for a non-voter.
        let voters_after: BTreeSet<u64> = [1, 2].into();
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::SetNodeDrain {
                    node_id: 3,
                    draining: true,
                },
                &[1, 2, 3].into(),
                &voters_after
            ),
            CpResponse::CatalogVersion(_)
        ));
        assert!(matches!(
            catalog.apply_entry(
                CpRequest::RemoveStorageNode { node_id: 3 },
                &[1, 2, 3].into(),
                &voters_after
            ),
            CpResponse::Rejected(ref msg) if msg.contains("at least 3")
        ));
    }

    #[test]
    fn persisted_types_refuse_unknown_fields_and_old_catalogs_are_at_version_1() {
        let catalog = bootstrapped();
        let mut json = serde_json::to_value(&catalog).unwrap();
        json.as_object_mut().unwrap().remove("cluster_version");
        let old: CpReplicatedCatalog = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(old.cluster_version, FIRST_CLUSTER_VERSION);
        json["tablets"][0]["split_point"] = 7.into();
        assert!(serde_json::from_value::<CpReplicatedCatalog>(json).is_err());
        let mut json = serde_json::to_value(&catalog).unwrap();
        json["placement_layouts"] = serde_json::json!([]);
        assert!(serde_json::from_value::<CpReplicatedCatalog>(json).is_err());
        let command = r#"{"SetNodeMembership":{"node_id":1,"healthy":true,"draining":true}}"#;
        assert!(serde_json::from_str::<CpRequest>(command).is_err());
        let command = r#"{"SetNodeMembership":{"node_id":1,"healthy":true}}"#;
        assert!(serde_json::from_str::<CpRequest>(command).is_ok());
    }

    /// The fields a catalog holds at the first cluster version. A new field must be omitted
    /// while it holds its default and keep it until the cluster version that introduces it is
    /// in force, or the previous release cannot read the catalog during a rolling upgrade.
    #[test]
    fn a_catalog_at_the_first_cluster_version_holds_only_fields_of_that_version() {
        let mut catalog = bootstrapped();
        catalog.apply_request(CpRequest::EnsureRouteKey {
            route_key: "tenant-a".into(),
            shared_k: None,
        });
        let json = serde_json::to_value(&catalog).unwrap();
        let keys = |value: &serde_json::Value| -> BTreeSet<String> {
            value.as_object().unwrap().keys().cloned().collect()
        };
        let expected = |names: &[&str]| -> BTreeSet<String> {
            names.iter().map(|name| name.to_string()).collect()
        };
        assert_eq!(
            keys(&json),
            expected(&[
                "catalog_version",
                "cluster_version",
                "next_scope_id",
                "default_shared_k",
                "storage_nodes",
                "route_key_to_scope",
                "scope_to_route_key",
                "scope_placements",
                "scope_quotas",
                "tablets",
                "migrations_completed",
                "failovers_completed",
                "committed_client_mutations",
            ])
        );
        assert_eq!(
            keys(&json["tablets"][0]),
            expected(&[
                "scope_group",
                "tablet_id",
                "slot_start",
                "slot_end_inclusive",
                "epoch",
                "allocated_epoch",
                "backfill_started",
                "primary",
                "secondary",
                "primary_caught_up",
                "secondary_caught_up",
                "primary_verified_seq",
                "secondary_verified_seq",
                "committed_seq",
                "primary_pending_time_ranges",
                "secondary_backfill_cut_seq",
                "secondary_pending_time_ranges",
                "backfill_donor_node",
                "covered_time_bounds",
                "retained_donors",
                "active_migration",
            ])
        );
    }

    async fn apply(store: &mut CpRaftStore, entries: Vec<CpEntry>) -> io::Result<()> {
        let stream = futures_util::stream::iter(entries.into_iter().map(|entry| Ok((entry, None))));
        store.apply(stream).await
    }

    fn normal(index: u64, request: CpRequest) -> CpEntry {
        CpEntry {
            log_id: log_id(index),
            payload: EntryPayload::Normal(request),
        }
    }

    fn membership(index: u64, voters: &[u64], learners: &[u64]) -> CpEntry {
        let nodes: BTreeSet<u64> = voters.iter().chain(learners).copied().collect();
        CpEntry {
            log_id: log_id(index),
            payload: EntryPayload::Membership(openraft::Membership::new_with_defaults(
                vec![voters.iter().copied().collect()],
                nodes,
            )),
        }
    }

    fn bootstrap_entry(index: u64) -> CpEntry {
        let catalog = bootstrapped();
        normal(
            index,
            CpRequest::BootstrapCluster {
                storage_nodes: vec![1, 2, 3],
                shared_shuffle_k: 2,
                initial_tablets: catalog
                    .tablets
                    .values()
                    .map(|t| SerTabletSpec {
                        scope_group: t.scope_group,
                        tablet_id: t.tablet_id,
                        slot_start: t.slot_start,
                        slot_end_inclusive: t.slot_end_inclusive,
                        epoch: t.epoch,
                        primary: t.primary,
                        secondary: t.secondary,
                    })
                    .collect(),
            },
        )
    }

    #[tokio::test]
    async fn a_build_stops_at_a_raise_beyond_it_and_refuses_state_it_cannot_run() {
        let entries = vec![
            membership(1, &[1, 2, 3], &[4]),
            bootstrap_entry(2),
            normal(3, raise(2, &[1, 2, 3, 4])),
            normal(
                4,
                CpRequest::EnsureRouteKey {
                    route_key: "tenant-a".into(),
                    shared_k: None,
                },
            ),
        ];
        // A build of the next release applies the raise.
        let mut next = CpRaftStore::with_versions(NEXT);
        apply(&mut next, entries.clone()).await.unwrap();
        assert_eq!(next.catalog_snapshot().cluster_version, 2);
        assert_eq!(next.incompatibility(), None);

        // A build of this release applies up to the raise and stops there without applying it.
        let mut old = CpRaftStore::with_versions(V1);
        apply(&mut old, entries[..2].to_vec()).await.unwrap();
        let error = apply(&mut old, entries[2..].to_vec()).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        let reason = old.incompatibility().unwrap();
        assert!(
            reason.contains("Raft entry 3 is at cluster version 2"),
            "{reason}"
        );
        {
            let applied = old.inner.read();
            assert_eq!(applied.last_applied_log, Some(log_id(2)));
            assert_eq!(applied.catalog.cluster_version, 1);
            assert!(applied.catalog.route_key_to_scope.is_empty());
        }

        // A raise the state machine discards stops no build.
        let mut discarded = CpRaftStore::with_versions(V1);
        let mut skipped = entries.clone();
        skipped[2] = normal(3, raise(2, &[1, 2, 3]));
        apply(&mut discarded, skipped).await.unwrap();
        assert_eq!(discarded.catalog_snapshot().cluster_version, 1);

        // Nor does it install a snapshot at a cluster version it cannot run.
        let snapshot = next.build_snapshot().await.unwrap();
        let mut fresh = CpRaftStore::with_versions(V1);
        let error = fresh
            .install_snapshot(&snapshot.meta, snapshot.snapshot.clone())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        assert!(fresh.incompatibility().unwrap().contains("snapshot"));
        let mut upgraded = CpRaftStore::with_versions(NEXT);
        upgraded
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        assert_eq!(upgraded.catalog_snapshot().cluster_version, 2);
    }

    #[test]
    fn a_voter_image_at_a_cluster_version_the_build_cannot_run_does_not_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        let mut image = CpStoreInner::default();
        image.catalog.cluster_version = 2;
        std::fs::write(&path, serde_json::to_vec(&image).unwrap()).unwrap();
        let error = socket::RaftDisk::open_store(path.clone(), true, V1)
            .err()
            .unwrap();
        assert!(
            error.contains(
                "raft-state.json is at cluster version 2, and this build runs cluster versions 1"
            ),
            "{error}"
        );
        let store = socket::RaftDisk::open_store(path, true, NEXT).unwrap();
        assert_eq!(store.catalog_snapshot().cluster_version, 2);
    }

    fn report(versions: VersionRange) -> BuildReport {
        BuildReport {
            release: "test".into(),
            cluster_versions: versions,
            peer_protocol: peer_protocol(),
        }
    }

    #[test]
    fn the_leader_raises_once_every_member_announced_a_build_that_runs_the_next_version() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let clocks = [1, 2, 3]
            .into_iter()
            .map(|id| (NodeId(id), clock.clone() as Arc<dyn Clock>))
            .collect();
        let config = OpenRaftClusterConfig {
            cluster_versions: NEXT,
            ..OpenRaftClusterConfig::default()
        };
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster =
            OpenRaftCluster::bootstrap_three_voter(config, clocks, &nodes, 2, &specs).unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        assert_eq!(leader.raise_cluster_version_if_ready().unwrap(), None);
        leader.record_build(NodeId(1), report(NEXT));
        leader.record_build(NodeId(2), report(NEXT));
        // Node 3 still runs a build of this release.
        leader.record_build(NodeId(3), report(V1));
        assert_eq!(leader.raise_cluster_version_if_ready().unwrap(), None);
        // A fourth node may join with either build before the raise.
        leader.record_build(NodeId(4), report(V1));
        assert_eq!(leader.check_join(NodeId(4)), Ok(()));
        assert!(leader.check_join(NodeId(5)).is_err());
        leader.record_build(NodeId(3), report(NEXT));
        // An announcement older than failure detection no longer counts.
        clock.advance_ns(leader.lease_timing.t_detect_ns + 1);
        leader.record_build(NodeId(1), report(NEXT));
        leader.record_build(NodeId(2), report(NEXT));
        assert_eq!(leader.raise_cluster_version_if_ready().unwrap(), None);
        leader.record_build(NodeId(3), report(NEXT));
        // A join holds raises off until its membership change returns.
        let held = leader
            .join_learner(NodeId(1), || {
                Ok(leader.raise_cluster_version_if_ready().unwrap())
            })
            .unwrap();
        assert_eq!(held, None);
        assert_eq!(leader.raise_cluster_version_if_ready().unwrap(), Some(2));
        cluster
            .wait_for_log_convergence(Duration::from_secs(3))
            .unwrap();
        for &node in &nodes {
            assert_eq!(cluster.voter(node).unwrap().cluster_version(), 2);
        }
        // After it, only a build that runs cluster version 2 may join.
        leader.record_build(NodeId(4), report(V1));
        let refused = leader.check_join(NodeId(4)).unwrap_err();
        assert!(refused.contains("cluster version 2"), "{refused}");
        leader.record_build(NodeId(4), report(NEXT));
        assert_eq!(leader.check_join(NodeId(4)), Ok(()));
        // This build runs nothing newer.
        assert_eq!(leader.raise_cluster_version_if_ready().unwrap(), None);
    }

    #[test]
    fn raise_cluster_version_defers_while_tombstoned_learner_remains_in_raft_membership() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let clocks = [1, 2, 3]
            .into_iter()
            .map(|id| (NodeId(id), clock.clone() as Arc<dyn Clock>))
            .collect();
        let config = OpenRaftClusterConfig {
            cluster_versions: NEXT,
            ..OpenRaftClusterConfig::default()
        };
        // Node 4 is in storage_nodes with zero tablets placed on it (specs only use 1..=3).
        let nodes = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster =
            OpenRaftCluster::bootstrap_three_voter(config, clocks, &nodes, 2, &specs).unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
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
            })
            .unwrap()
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

        // Even if every node (including tombstoned learner 4) reported NEXT, upgrade must defer
        // until the pending M2 learner removal finishes cleanly.
        for id in 1..=4 {
            leader.record_build(NodeId(id), report(NEXT));
        }
        assert_eq!(
            leader.raise_cluster_version_if_ready().unwrap(),
            None,
            "cluster version raise must defer while a tombstoned learner remains in Raft membership"
        );
    }

    #[test]
    fn conditional_write_rejects_stale_health_batch_and_prevents_tombstone_resurrection() {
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
        leader
            .propose(CpRequest::SetNodeDrain {
                node_id: 4,
                draining: true,
            })
            .unwrap();
        let term = leader.current_term();
        let stale_log_id = leader.ensure_applied_settled(term).unwrap();

        // Concurrent removal commits after `stale_log_id` was observed.
        leader
            .propose(CpRequest::RemoveStorageNode { node_id: 4 })
            .unwrap();
        let snap = leader.store().catalog_snapshot();
        assert!(!snap.storage_nodes.contains_key(&4));
        assert!(snap.removed_nodes.contains(&4));

        // Submitting a stale SetNodeMembership conditioned on `stale_log_id` must be rejected by
        // RaftCore without appending, so node 4 is never resurrected into `storage_nodes`.
        let err = leader
            .propose_if(
                term,
                stale_log_id,
                CpRequest::SetNodeMembership {
                    node_id: 4,
                    healthy: false,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, ControlPlaneError::InvalidMutation(ref m) if m.contains("stale conditional write precondition")),
            "expected stale precondition rejection, got {err:?}"
        );
        let after = leader.store().catalog_snapshot();
        assert!(!after.storage_nodes.contains_key(&4));
        assert!(after.removed_nodes.contains(&4));

        // Conditional write at the fresh settled log ID succeeds cleanly.
        let fresh_log_id = leader.ensure_applied_settled(term).unwrap();
        leader
            .propose_if(
                term,
                fresh_log_id,
                CpRequest::SetNodeMembership {
                    node_id: 3,
                    healthy: true,
                },
            )
            .unwrap();

        // Admission permit hook tracks in-flight count accurately.
        assert_eq!(leader.backup_admission.inflight(), 0);
        {
            let _permit = leader.try_acquire_proposal_permit().unwrap();
            assert_eq!(leader.backup_admission.inflight(), 1);
            let _member_ops = leader.member_ops_gate.lock();
            assert_eq!(leader.raise_cluster_version_if_ready().unwrap(), None);
        }
        assert_eq!(leader.backup_admission.inflight(), 0);
    }

    #[test]
    fn a_routing_reply_from_a_newer_cluster_version_names_the_upgrade() {
        let reply = |version: u16| {
            serde_json::to_vec(&serde_json::json!({
                "Ok": {"Ok": {"catalog": {"cluster_version": version, "placement_layouts": []}}}
            }))
            .unwrap()
        };
        let runs = cluster_versions();
        let newer = runs.max + 1;
        let error = socket::newer_catalog(&reply(newer)).unwrap().to_string();
        let expected = format!(
            "the cluster runs cluster version {newer}, and this build runs cluster versions {runs}; upgrade this process"
        );
        assert!(error.contains(&expected), "{error}");
        assert!(socket::newer_catalog(&reply(runs.max)).is_none());
        assert!(socket::newer_catalog(br#"{"Ok":{"Err":"x"}}"#).is_none());
    }

    #[test]
    fn w8_s10_old_and_v2_catalog_images_honor_serde_default_and_skip_empty_quota_ledger() {
        let v1_catalog = bootstrapped();
        let mut val = serde_json::to_value(&v1_catalog).unwrap();
        val.as_object_mut()
            .unwrap()
            .insert("quota_ledger".to_owned(), serde_json::Value::Null);
        let decoded: CpReplicatedCatalog = serde_json::from_value(val)
            .expect("catalog must accept serde(default) quota_ledger field");
        assert_eq!(decoded.cluster_version, FIRST_CLUSTER_VERSION);
        let reencoded = serde_json::to_value(&decoded).unwrap();
        assert!(
            reencoded.get("quota_ledger").is_none(),
            "inactive v1 catalog must skip serializing empty quota_ledger: {reencoded}"
        );
    }

    #[test]
    fn w8_s10_a1_activation_barrier_requires_all_members_on_v2_before_emitting_quota_ops() {
        let clock = Arc::new(SimClock::new(1_000_000_000));
        let clocks = [1, 2, 3]
            .into_iter()
            .map(|id| (NodeId(id), clock.clone() as Arc<dyn Clock>))
            .collect();
        let config = OpenRaftClusterConfig {
            cluster_versions: NEXT,
            ..OpenRaftClusterConfig::default()
        };
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        let cluster =
            OpenRaftCluster::bootstrap_three_voter(config, clocks, &nodes, 2, &specs).unwrap();
        let leader = cluster.wait_for_leader(Duration::from_secs(3)).unwrap();
        leader.record_build(NodeId(1), report(NEXT));
        leader.record_build(NodeId(2), report(NEXT));
        leader.record_build(NodeId(3), report(V1));

        // Mixed v1/v2 cluster: activation barrier holds at v1 and refuses proposing QuotaLedgerOp.
        assert_eq!(leader.raise_cluster_version_if_ready().unwrap(), None);
        assert!(!leader.is_a1_quota_active());
        let refused = leader.propose_quota_ledger(
            quota_ledger::QuotaLedgerCommand::AdvanceMinEffectiveMinute { minute: 100 },
        );
        assert!(
            matches!(refused, Err(ControlPlaneError::InvalidMutation(_))),
            "v1 cluster must refuse emitting QuotaLedgerOp: {refused:?}"
        );

        // Once node 3 announces NEXT (1..=2), raise_cluster_version_if_ready atomically activates v2.
        leader.record_build(NodeId(3), report(NEXT));
        assert_eq!(
            leader.raise_cluster_version_if_ready().unwrap(),
            Some(A1_QUOTA_CLUSTER_VERSION)
        );
        cluster
            .wait_for_log_convergence(Duration::from_secs(3))
            .unwrap();
        assert!(leader.is_a1_quota_active());

        let reply = leader
            .propose_quota_ledger(
                quota_ledger::QuotaLedgerCommand::AdvanceMinEffectiveMinute { minute: 123_456 },
            )
            .expect("v2 cluster must accept QuotaLedgerOp");
        assert!(matches!(
            reply,
            quota_ledger::QuotaLedgerReply::MinEffectiveMinuteAdvanced {
                min_effective_minute: 123_456,
                ..
            }
        ));
        let (ver, ledger) = leader.read_quota_ledger_linearizable().unwrap();
        assert_eq!(ver, A1_QUOTA_CLUSTER_VERSION);
        assert_eq!(ledger.and_then(|l| l.min_effective_minute), Some(123_456));
    }
}

// SPDX-License-Identifier: Apache-2.0
//! A control-plane transaction is one replayable OpenRaft operation. Both live
//! execution and recovery run the same catalog, membership and snapshot logic.

use super::*;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Record {
    Vote(CpVote),
    Append(Vec<CpEntry>),
    Commit {
        id: Option<CpLogId>,
        apply_blank: bool,
    },
    TruncateAfter(Option<CpLogId>),
    Purge(CpLogId),
    // Apply can be delivered independently of the log store. Keep just the
    // delivered batch, including membership entries, never a catalog image.
    Apply(Vec<CpEntry>),
    // A builder can lag a durable election blank. Record the live position
    // it observed, then reconstruct its bytes from the catalog at this point.
    BuildSnapshot(Option<CpLogId>),
    InstallSnapshot {
        meta: Box<CpSnapshotMeta>,
        image: String,
    },
}

impl Record {
    pub(super) fn operation(&self) -> &'static str {
        match self {
            Self::Vote(_) => "save_vote",
            Self::Append(_) => "append",
            Self::Commit { .. } => "save_committed",
            Self::TruncateAfter(_) => "truncate_after",
            Self::Purge(_) => "purge",
            Self::Apply(_) => "apply",
            Self::BuildSnapshot(_) => "build_snapshot",
            Self::InstallSnapshot { .. } => "install_snapshot",
        }
    }

    pub(super) fn execute(
        &self,
        state: &mut CpStoreInner,
        store: &CpRaftStore,
    ) -> io::Result<Vec<CpResponse>> {
        match self {
            Self::Vote(vote) => {
                if state.vote.is_some_and(|old| *vote < old) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "stale Raft vote",
                    ));
                }
                state.vote = Some(*vote);
            }
            Self::Append(entries) => {
                for entry in entries {
                    state.log.insert(entry.log_id.index, entry.clone());
                }
            }
            Self::Commit { id, apply_blank } => {
                if *apply_blank {
                    if !state.can_apply_blank(*id) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "invalid Raft election blank",
                        ));
                    }
                    state.durable_term_blank = *id;
                }
                state.committed = *id;
            }
            Self::TruncateAfter(id) => match id {
                Some(id) => {
                    if let Some(first) = id.index.checked_add(1) {
                        drop(state.log.split_off(&first));
                    }
                }
                None => state.log.clear(),
            },
            Self::Purge(id) => {
                state.last_purged_log_id = Some(*id);
                state.log.retain(|&index, _| index > id.index);
            }
            Self::Apply(entries) => {
                let mut responses = Vec::with_capacity(entries.len());
                for entry in entries {
                    responses.push(state.apply_raft_entry(entry, store)?);
                }
                state.durable_term_blank = None;
                return Ok(responses);
            }
            Self::BuildSnapshot(at) => {
                let meta = CpSnapshotMeta {
                    last_log_id: *at,
                    last_membership: state.last_membership.clone(),
                };
                let bytes = serde_json::to_vec(&PersistedSnapshotImage {
                    meta: meta.clone(),
                    catalog: state.catalog.clone(),
                })?;
                state.current_snapshot = Some((meta, bytes));
                state.snapshots_built = state.snapshots_built.saturating_add(1);
            }
            Self::InstallSnapshot { meta, image } => {
                // TLA+ InstallSnapshot: refuse incompatible data before decoding it.
                store.check_runs(
                    upgrade::probe_cluster_version(image.as_bytes())?,
                    "the leader's snapshot",
                )?;
                let decoded: PersistedSnapshotImage = serde_json::from_str(image)?;
                if decoded.meta != **meta {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "snapshot metadata mismatch",
                    ));
                }
                state.last_applied_log = meta.last_log_id;
                state.durable_term_blank = None;
                state.last_membership = meta.last_membership.clone();
                state.catalog = decoded.catalog;
                state
                    .plan_tracker
                    .reset_for_snapshot(state.last_applied_log, state.catalog.catalog_version);
                state.current_snapshot = Some((decoded.meta, image.as_bytes().to_vec()));
                state.snapshots_installed = state.snapshots_installed.saturating_add(1);
            }
        }
        Ok(Vec::new())
    }
}

impl CpStoreInner {
    // A term-opening blank changes only the cursor, and only if its whole
    // prefix was already applied. Never infer this from the vote alone.
    pub(super) fn can_apply_blank(&self, committed: Option<CpLogId>) -> bool {
        let (Some(prev), Some(id)) = (self.last_applied_log, committed) else {
            return false;
        };
        self.committed == Some(prev)
            && prev.index.checked_add(1) == Some(id.index)
            && prev.leader_id.term < id.leader_id.term
            && self
                .vote
                .is_some_and(|v| v.committed && v.leader_id == id.leader_id)
            && self
                .log
                .get(&id.index)
                .is_some_and(|e| e.log_id == id && matches!(e.payload, EntryPayload::Blank))
    }

    fn apply_raft_entry(&mut self, entry: &CpEntry, store: &CpRaftStore) -> io::Result<CpResponse> {
        let response = match &entry.payload {
            EntryPayload::Blank => CpResponse::CatalogVersion(self.catalog.catalog_version),
            EntryPayload::Normal(req) => {
                // Membership is evaluated at this log position, including
                // membership changes earlier in the same batch.
                let membership = self.last_membership.membership();
                let members = membership.nodes().map(|(&id, _)| id).collect();
                let voters = membership.voter_ids().collect();
                store.check_runs(
                    self.catalog.cluster_version_after(req, &members),
                    &format!("Raft entry {}", entry.log_id.index),
                )?;
                self.catalog.apply_entry_with_tracker(
                    req.clone(),
                    &members,
                    &voters,
                    Some(entry.log_id),
                    Some(&mut self.plan_tracker),
                )
            }
            EntryPayload::Membership(mem) => {
                self.last_membership = StoredMembership::new(Some(entry.log_id), mem.clone());
                CpResponse::CatalogVersion(self.catalog.catalog_version)
            }
        };
        self.last_applied_log = Some(entry.log_id);
        self.plan_tracker
            .sync_cursor(self.last_applied_log, self.catalog.catalog_version);
        Ok(response)
    }
}

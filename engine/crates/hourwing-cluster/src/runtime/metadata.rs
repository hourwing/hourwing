// SPDX-License-Identifier: Apache-2.0
//! Metric descriptions are append-only and infrequent. Read and write quorums
//! intersect even when ingress moves, including a stateless gateway.
use super::*;
use crate::peer_rpc::{METADATA_READ, METADATA_WRITE};
use parking_lot::Condvar;

pub(crate) type Families = BTreeMap<String, Vec<PersistedMetricRecord>>;

const METADATA_GATE_WAIT: Duration = Duration::from_secs(6);

#[derive(Default)]
struct MetadataGateState {
    frozen_owner: Option<(String, Instant)>,
    inflight_writers: usize,
}

/// Short-lived metadata entry gate protecting `cluster_meta.json` during online backup cuts
/// (§2.1(4)) and pre-removal founding-majority metadata reconciliation (§3.3, §6.2).
#[derive(Default)]
pub(crate) struct MetadataFreezeGate {
    state: Mutex<MetadataGateState>,
    wake: Condvar,
}

struct MetadataWritePermit<'a> {
    gate: &'a MetadataFreezeGate,
}

impl Drop for MetadataWritePermit<'_> {
    fn drop(&mut self) {
        let mut st = self.gate.state.lock();
        st.inflight_writers = st.inflight_writers.saturating_sub(1);
        if st.inflight_writers == 0 {
            self.gate.wake.notify_all();
        }
    }
}

impl MetadataFreezeGate {
    fn expire_if_needed(st: &mut MetadataGateState, now: Instant) -> bool {
        if st.frozen_owner.as_ref().is_some_and(|(_, d)| now >= *d) {
            st.frozen_owner = None;
            true
        } else {
            false
        }
    }

    fn enter_write(&self, deadline: Instant) -> Result<MetadataWritePermit<'_>, String> {
        let mut st = self.state.lock();
        loop {
            let now = Instant::now();
            if Self::expire_if_needed(&mut st, now) {
                self.wake.notify_all();
            }
            let Some((_, freeze_until)) = &st.frozen_owner else {
                st.inflight_writers += 1;
                return Ok(MetadataWritePermit { gate: self });
            };
            if now >= deadline {
                return Err(
                    "metadata writes temporarily paused by online backup or membership reconciliation; retry"
                        .into(),
                );
            }
            let wake_at = (*freeze_until).min(deadline);
            let _ = self.wake.wait_until(&mut st, wake_at);
        }
    }

    pub(crate) fn freeze_and_drain(&self, owner: &str, deadline: Instant) -> Result<(), String> {
        if owner.is_empty() {
            return Err("metadata freeze owner must be non-empty".into());
        }
        let mut st = self.state.lock();
        let now = Instant::now();
        Self::expire_if_needed(&mut st, now);
        if now >= deadline {
            return Err("metadata freeze deadline already elapsed".into());
        }
        if let Some((active, _)) = &st.frozen_owner {
            if active != owner {
                return Err(format!(
                    "metadata already frozen by another owner ({active})"
                ));
            }
        } else {
            st.frozen_owner = Some((owner.to_owned(), deadline));
        }
        while st.inflight_writers > 0 {
            let now = Instant::now();
            if now >= deadline {
                if st.frozen_owner.as_ref().is_some_and(|(o, _)| o == owner) {
                    st.frozen_owner = None;
                    self.wake.notify_all();
                }
                return Err("timed out draining in-flight metadata writes for freeze".into());
            }
            let _ = self.wake.wait_until(&mut st, deadline);
        }
        let final_now = Instant::now();
        Self::expire_if_needed(&mut st, final_now);
        if st.frozen_owner.as_ref().is_none_or(|(o, _)| o != owner) || final_now >= deadline {
            self.wake.notify_all();
            return Err("metadata freeze expired before draining completed".into());
        }
        Ok(())
    }

    pub(crate) fn is_frozen_by(&self, owner: &str) -> bool {
        let mut st = self.state.lock();
        if Self::expire_if_needed(&mut st, Instant::now()) {
            self.wake.notify_all();
        }
        st.frozen_owner.as_ref().is_some_and(|(o, _)| o == owner) && st.inflight_writers == 0
    }

    pub(crate) fn unfreeze(&self, owner: &str) -> bool {
        let mut st = self.state.lock();
        if st.frozen_owner.as_ref().is_some_and(|(o, _)| o == owner) {
            st.frozen_owner = None;
            self.wake.notify_all();
            true
        } else {
            false
        }
    }
}

/// Snapshot of a node's `cluster_meta.json` state fixed under `persist_lock` while frozen.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MetadataFreezeSnapshot {
    pub has_file: bool,
    pub sha256: Option<String>,
    pub bytes: u64,
    pub scopes: usize,
}

pub(super) fn records(cat: &MetadataCatalog, metric: Option<&str>) -> Families {
    let entries = |(name, infos): (&String, &Vec<crate::metric_catalog::MetricInfo>)| {
        (
            name.clone(),
            infos
                .iter()
                .map(|info| PersistedMetricRecord {
                    kind: info.kind.to_owned(),
                    help: info.help.clone(),
                    unit: info.unit.clone(),
                })
                .collect(),
        )
    };
    match metric {
        Some(name) => cat
            .families()
            .get_key_value(name)
            .into_iter()
            .map(entries)
            .collect(),
        None => cat.families().iter().map(entries).collect(),
    }
}

pub(crate) fn merge_families_dedup(target: &mut Families, incoming: Families) {
    for (name, infos) in incoming {
        let bucket = target.entry(name).or_default();
        for info in infos {
            if !bucket
                .iter()
                .any(|r| r.kind == info.kind && r.help == info.help && r.unit == info.unit)
            {
                bucket.push(info);
            }
        }
    }
}

impl ClusterRuntime {
    pub(super) fn local_metadata(&self, scope: ScopeId, metric: Option<&str>) -> Families {
        self.metadata_by_scope
            .read()
            .get(&scope)
            .map(|cat| records(cat, metric))
            .unwrap_or_default()
    }

    /// Returns all persisted metric metadata grouped by raw `ScopeId` on this node.
    pub(crate) fn local_all_metadata(&self) -> BTreeMap<u32, Families> {
        self.metadata_by_scope
            .read()
            .iter()
            .filter(|(_, cat)| !cat.families().is_empty())
            .map(|(sid, cat)| (sid.0, records(cat, None)))
            .collect()
    }

    fn apply_local_metadata_inner(&self, scope: ScopeId, updates: &Families) -> Result<(), String> {
        let _guard = self.persist_lock.lock();
        let catalogs = self.metadata_by_scope.read();
        let empty = MetadataCatalog::default();
        let current = catalogs.get(&scope).map(Arc::as_ref).unwrap_or(&empty);
        let mut updated: Option<MetadataCatalog> = None;
        for (family, items) in updates {
            if family.is_empty() {
                return Err("metric metadata family name must be non-empty".into());
            }
            for item in items {
                let record = MetricMetadata {
                    family,
                    kind: leak_or_static_metric_kind(&item.kind),
                    help: &item.help,
                    unit: &item.unit,
                };
                if updated
                    .as_ref()
                    .unwrap_or(current)
                    .can_admit(record, usize::MAX)
                {
                    updated
                        .get_or_insert_with(|| current.clone())
                        .insert(record);
                }
            }
        }
        if let Some(cat) = updated {
            let mut next = catalogs.clone();
            drop(catalogs);
            next.insert(scope, Arc::new(cat));
            self.save_cluster_meta(&next)?;
            *self.metadata_by_scope.write() = next;
        }
        Ok(())
    }

    pub(super) fn apply_local_metadata(
        &self,
        scope: ScopeId,
        updates: &Families,
    ) -> Result<(), String> {
        let _permit = self
            .metadata_gate
            .enter_write(Instant::now() + METADATA_GATE_WAIT)?;
        self.apply_local_metadata_inner(scope, updates)
    }

    /// Controlled metadata re-apply channel (§6.2): bypasses ONLY the metadata gate wait for
    /// the active freeze `owner`, while still enforcing ownership, scope validation, `persist_lock`,
    /// atomic `cluster_meta.json` write + `fsync`, and in-memory publication.
    pub(crate) fn apply_local_metadata_controlled(
        &self,
        owner: &str,
        scope: ScopeId,
        updates: &Families,
    ) -> Result<(), String> {
        if !self.metadata_gate.is_frozen_by(owner) {
            return Err(format!(
                "controlled metadata re-apply rejected: metadata gate not frozen by owner ({owner})"
            ));
        }
        self.apply_local_metadata_inner(scope, updates)
    }

    /// Freezes local metadata admission, drains in-flight `apply_local_metadata` calls, captures
    /// the exact `cluster_meta.json` digest under `persist_lock`, and immediately releases
    /// `persist_lock` before returning.
    pub(crate) fn freeze_local_metadata(
        &self,
        owner: &str,
        deadline: Instant,
    ) -> Result<MetadataFreezeSnapshot, String> {
        self.metadata_gate.freeze_and_drain(owner, deadline)?;
        let snapshot_res = (|| -> Result<MetadataFreezeSnapshot, String> {
            let _guard = self.persist_lock.lock();
            let scopes = self
                .metadata_by_scope
                .read()
                .values()
                .filter(|c| !c.families().is_empty())
                .count();
            let path = self.config.cluster_dir.join(CLUSTER_META_FILENAME);
            match std::fs::read(&path) {
                Ok(bytes) => {
                    // Validate JSON & scope keys are well-formed.
                    let parsed: PersistedClusterMeta = serde_json::from_slice(&bytes)
                        .map_err(|e| format!("invalid cluster_meta.json during freeze: {e}"))?;
                    use sha2::{Digest, Sha256};
                    let digest = Sha256::digest(&bytes);
                    let mut hex = String::with_capacity(64);
                    for b in digest {
                        use std::fmt::Write as _;
                        let _ = write!(&mut hex, "{b:02x}");
                    }
                    Ok(MetadataFreezeSnapshot {
                        has_file: true,
                        sha256: Some(hex),
                        bytes: bytes.len() as u64,
                        scopes: scopes.max(parsed.metadata_by_scope.len()),
                    })
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(MetadataFreezeSnapshot {
                    has_file: false,
                    sha256: None,
                    bytes: 0,
                    scopes,
                }),
                Err(err) => Err(format!("read cluster_meta.json during freeze: {err}")),
            }
        })();
        if snapshot_res.is_err() {
            self.metadata_gate.unfreeze(owner);
        }
        snapshot_res
    }

    pub(crate) fn unfreeze_local_metadata(&self, owner: &str) -> bool {
        self.metadata_gate.unfreeze(owner)
    }

    fn metadata_quorum<T>(
        &self,
        local: impl Fn() -> Result<T, String>,
        remote: impl Fn(&crate::peer_rpc::PeerRpc, u64) -> io::Result<T>,
    ) -> Result<Vec<T>, ClusterHttpError> {
        let Some(product) = &self.product else {
            return local()
                .map(|v| vec![v])
                .map_err(ClusterHttpError::unavailable);
        };
        let rpc = &product.rpc;
        let mut replies = Vec::new();
        for id in rpc.peers.keys().copied() {
            let value = if id == rpc.id {
                local()
            } else {
                remote(rpc, id).map_err(|e| e.to_string())
            };
            if let Ok(reply) = value {
                replies.push(reply);
            }
        }
        if replies.len() <= rpc.peers.len() / 2 {
            return Err(ClusterHttpError::unavailable(
                "metric metadata quorum unavailable",
            ));
        }
        Ok(replies)
    }

    pub(super) fn replicate_metadata(
        &self,
        scope: ScopeId,
        updates: &MetadataUpdates,
    ) -> Result<(), ClusterHttpError> {
        let mut families = Families::new();
        for rec in updates.iter() {
            families
                .entry(rec.family.to_owned())
                .or_default()
                .push(PersistedMetricRecord {
                    kind: rec.kind.to_owned(),
                    help: rec.help.to_owned(),
                    unit: rec.unit.to_owned(),
                });
        }
        self.metadata_quorum(
            || self.apply_local_metadata(scope, &families),
            |rpc, id| rpc.call(id, METADATA_WRITE, &(scope, &families)),
        )?;
        Ok(())
    }

    pub(super) fn read_metadata(
        &self,
        scope: ScopeId,
        metric: Option<&str>,
    ) -> Result<Families, ClusterHttpError> {
        let replies = self.metadata_quorum(
            || Ok(self.local_metadata(scope, metric)),
            |rpc, id| rpc.call(id, METADATA_READ, &(scope, metric)),
        )?;
        let mut merged = Families::new();
        for families in replies {
            merge_families_dedup(&mut merged, families);
        }
        Ok(merged)
    }

    /// Reconciles founding-peer `cluster_meta.json` before retiring a founding storage node (§3.3):
    /// 1. Freezes metadata admission on reachable active founding peers (requiring strict majority
    ///    of all founding peers AND every remaining founding peer to freeze).
    /// 2. Reads all scopes' metadata from those frozen active founding peers and merges/deduplicates
    ///    by scope and metric family.
    /// 3. Re-applies the merged metadata to every `remaining_founding` peer via the controlled
    ///    re-apply channel (bypassing only the freeze wait while holding `persist_lock` + `fsync`).
    /// 4. Unfreezes all frozen peers via RAII guard on every exit path.
    pub(crate) fn reconcile_founding_metadata_before_removal(
        &self,
        active_founding: &BTreeSet<u64>,
        remaining_founding: &BTreeSet<u64>,
        removing_node: u64,
    ) -> Result<(), ControlPlaneError> {
        let Some(product) = &self.product else {
            return Ok(());
        };
        let total_founding = product.rpc.peers.len();
        if remaining_founding.len() <= total_founding / 2 {
            return Err(ControlPlaneError::InvalidMutation(format!(
                "cannot remove founding peer {removing_node}: remaining founding peers {remaining_founding:?} do not form a strict majority of {total_founding}"
            )));
        }
        let owner = format!(
            "m2-remove-{removing_node}-{}",
            crate::runtime::product::backup::random_hex_128()
        );
        let lease_ms = 5_000u64;
        let targets: Vec<u64> = active_founding.iter().copied().collect();

        struct MetadataUnfreezeGuard<'a> {
            runtime: &'a ClusterRuntime,
            owner: String,
            frozen_nodes: Vec<u64>,
        }
        impl Drop for MetadataUnfreezeGuard<'_> {
            fn drop(&mut self) {
                if self.frozen_nodes.is_empty() {
                    return;
                }
                let req = crate::runtime::product::backup::BackupRpcRequest::MetadataUnfreezeV2 {
                    owner: self.owner.clone(),
                };
                let _ = self.runtime.fanout_backup_rpc(&self.frozen_nodes, &req);
            }
        }

        let mut guard = MetadataUnfreezeGuard {
            runtime: self,
            owner: owner.clone(),
            frozen_nodes: Vec::new(),
        };
        let freeze_req = crate::runtime::product::backup::BackupRpcRequest::MetadataFreezeV2 {
            owner: owner.clone(),
            lease_ms,
        };
        let mut frozen_set = BTreeSet::new();
        for (nid, res) in self.fanout_backup_rpc(&targets, &freeze_req) {
            if matches!(
                res,
                Ok(crate::runtime::product::backup::BackupRpcReply::MetadataFrozenV2(_))
            ) {
                frozen_set.insert(nid);
                guard.frozen_nodes.push(nid);
            }
        }
        if frozen_set.len() <= total_founding / 2 {
            return Err(ControlPlaneError::QuorumUnavailable(format!(
                "cannot reconcile metadata before removing node {removing_node}: only {} of {total_founding} founding peers reachable for metadata freeze",
                frozen_set.len()
            )));
        }
        for &rem in remaining_founding {
            if !frozen_set.contains(&rem) {
                return Err(ControlPlaneError::QuorumUnavailable(format!(
                    "cannot remove founding peer {removing_node}: remaining founding peer {rem} is unreachable for metadata reconciliation"
                )));
            }
        }

        // Read all scopes' metadata from every frozen active founding peer (a strict majority).
        let read_nodes: Vec<u64> = frozen_set.iter().copied().collect();
        let read_req = crate::runtime::product::backup::BackupRpcRequest::MetadataReadAllV2 {
            owner: owner.clone(),
        };
        let mut merged_by_scope: BTreeMap<u32, Families> = BTreeMap::new();
        let mut read_ok = 0usize;
        for (nid, res) in self.fanout_backup_rpc(&read_nodes, &read_req) {
            match res {
                Ok(crate::runtime::product::backup::BackupRpcReply::MetadataAllV2 {
                    by_scope,
                }) => {
                    read_ok += 1;
                    for (scope_raw, fams) in by_scope {
                        merge_families_dedup(merged_by_scope.entry(scope_raw).or_default(), fams);
                    }
                }
                Ok(other) => {
                    return Err(ControlPlaneError::QuorumUnavailable(format!(
                        "unexpected metadata read reply from founding peer {nid}: {other:?}"
                    )));
                }
                Err(err) => {
                    tracing::warn!(node = nid, error = %err, "founding peer metadata read failed");
                }
            }
        }
        if read_ok <= total_founding / 2 {
            return Err(ControlPlaneError::QuorumUnavailable(format!(
                "metadata read quorum failed before removing node {removing_node}: {read_ok}/{total_founding}"
            )));
        }

        // Controlled re-apply of merged metadata to every remaining founding peer.
        let remaining_vec: Vec<u64> = remaining_founding.iter().copied().collect();
        for (scope_raw, families) in &merged_by_scope {
            if families.is_empty() {
                continue;
            }
            let apply_req =
                crate::runtime::product::backup::BackupRpcRequest::MetadataControlledApplyV2 {
                    owner: owner.clone(),
                    scope: *scope_raw,
                    families: families.clone(),
                };
            for (nid, res) in self.fanout_backup_rpc(&remaining_vec, &apply_req) {
                match res {
                    Ok(crate::runtime::product::backup::BackupRpcReply::MetadataAppliedV2) => {}
                    Ok(other) => {
                        return Err(ControlPlaneError::QuorumUnavailable(format!(
                            "unexpected controlled metadata apply reply from founding peer {nid}: {other:?}"
                        )));
                    }
                    Err(err) => {
                        return Err(ControlPlaneError::QuorumUnavailable(format!(
                            "controlled metadata backfill to remaining founding peer {nid} failed: {err}"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_freeze_gate_drains_writers_allows_controlled_owner_and_wakes_waiters() {
        let gate = Arc::new(MetadataFreezeGate::default());
        let deadline = Instant::now() + Duration::from_secs(2);

        // Regular writer enters; freeze waits until it drops, then holds gate.
        let w = gate.enter_write(deadline).expect("regular writer enters");
        let g2 = Arc::clone(&gate);
        let freezer = std::thread::spawn(move || {
            g2.freeze_and_drain("owner-1", Instant::now() + Duration::from_secs(2))
        });
        std::thread::sleep(Duration::from_millis(20));
        assert!(!gate.is_frozen_by("owner-1"));
        drop(w);
        freezer.join().unwrap().expect("freeze drains cleanly");
        assert!(gate.is_frozen_by("owner-1"));
        assert!(!gate.is_frozen_by("other-owner"));

        // Different owner cannot freeze or unfreeze.
        assert!(gate
            .freeze_and_drain("other-owner", Instant::now() + Duration::from_millis(100))
            .is_err());
        assert!(!gate.unfreeze("other-owner"));

        // Queued regular writer blocks until owner-1 unfreezes.
        let g3 = Arc::clone(&gate);
        let waiter = std::thread::spawn(move || {
            let started = Instant::now();
            let _p = g3
                .enter_write(Instant::now() + Duration::from_secs(2))
                .expect("writer resumes after unfreeze");
            started.elapsed()
        });
        std::thread::sleep(Duration::from_millis(30));
        assert!(gate.unfreeze("owner-1"));
        let waited = waiter.join().unwrap();
        assert!(waited >= Duration::from_millis(20));
    }
}

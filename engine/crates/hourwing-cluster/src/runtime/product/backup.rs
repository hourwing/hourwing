// SPDX-License-Identifier: Apache-2.0
//! Two-phase online consistent cluster backup cut (`Stage 2 S5-3`).
//!
//! Coordinates a cluster-wide consistent cut across all active storage nodes with zero
//! write errors (incoming writes queue briefly in `PrimaryWrites` while in-flight groups
//! finish and per-node hard-link snapshots are captured):
//! - Phase 1 (`Prepare`): verifies storage health and runs a warm-up L0 checkpoint before
//!   freezing writes so staging is nearly empty during Phase 2.
//! - Phase 2a (`FreezePrimary`): pauses new primary write group claims across all storage
//!   nodes (bounded by an auto-expiring lease), drains in-flight RF=2 primary groups, and
//!   collects every local primary's `(tablet_id, epoch, committed_seq)`.
//! - Phase 2b (`CaptureSnapshot`): under exclusive WAL + pool locks, advances RF=2
//!   secondaries up to their primaries' committed watermarks, checkpoints staging to L0,
//!   rotates WAL, publishes atomic `MANIFEST`, hard-links immutable data/catalog files and
//!   copies `MANIFEST`, live WAL, and `raft-state.json` into `<cluster_dir>/backups/<cut_id>/`.
//! - Phase 2c (`UnfreezePrimary`): always unfreezes all storage nodes (including on error
//!   via an RAII drop guard).

use super::*;
use crate::peer_rpc;
use hourwing_faultfs::{Fs, RealFs};
use hourwing_tablet_store::OnlineSnapshotSummary;
use rand::rngs::OsRng;
use rand::RngCore;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_FREEZE_LEASE_MS: u64 = 5_000;
const MIN_FREEZE_LEASE_MS: u64 = 500;
const MAX_FREEZE_LEASE_MS: u64 = 15_000;
const BACKUPS_DIR_NAME: &str = "backups";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub(crate) enum BackupRpcRequest {
    Prepare,
    FreezePrimary {
        cut_id: String,
        lease_ms: u64,
    },
    CaptureSnapshot {
        cut_id: String,
        primary_commits: Vec<(u64, u64, u64)>,
    },
    UnfreezePrimary {
        cut_id: String,
    },
    CleanupSnapshot {
        cut_id: String,
    },
    MetadataFreezeV2 {
        owner: String,
        lease_ms: u64,
    },
    MetadataReadAllV2 {
        owner: String,
    },
    MetadataControlledApplyV2 {
        owner: String,
        scope: u32,
        families: crate::runtime::metadata::Families,
    },
    MetadataUnfreezeV2 {
        owner: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct BackupTabletReceipt {
    pub tablet_id: u64,
    pub epoch: u64,
    pub role: String,
    pub durable_seq: u64,
    pub committed_seq: u64,
    pub checkpoint_cut_seq: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct NodeBackupReceipt {
    pub node_id: u64,
    pub snapshot_dir: String,
    pub files: usize,
    pub bytes: u64,
    pub tablets: Vec<BackupTabletReceipt>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum BackupRpcReply {
    Prepared,
    Frozen {
        primary_commits: Vec<(u64, u64, u64)>,
    },
    Captured(NodeBackupReceipt),
    Unfrozen,
    Cleaned {
        removed: bool,
    },
    MetadataFrozenV2(crate::runtime::metadata::MetadataFreezeSnapshot),
    MetadataAllV2 {
        by_scope: BTreeMap<u32, crate::runtime::metadata::Families>,
    },
    MetadataAppliedV2,
    MetadataUnfrozenV2 {
        released: bool,
    },
}

pub(crate) fn validate_cut_id(cut_id: &str) -> Result<(), String> {
    let bytes = cut_id.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 || cut_id.contains("..") {
        return Err(
            "cut_id must be 1..=64 ASCII characters matching [A-Za-z0-9][A-Za-z0-9._-]* without '..'"
                .into(),
        );
    }
    if !bytes[0].is_ascii_alphanumeric()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(
            "cut_id must be 1..=64 ASCII characters matching [A-Za-z0-9][A-Za-z0-9._-]* without '..'"
                .into(),
        );
    }
    Ok(())
}

pub(crate) fn random_hex_128() -> String {
    let mut bytes = [0u8; 16];
    OsRng.fill_bytes(&mut bytes);
    let mut out = String::with_capacity(32);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn default_cut_id() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis());
    format!("cut-{ms}-{}", &random_hex_128()[..16])
}

fn ensure_private_dir(path: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!(
                    "backup directory path {} is not a real directory",
                    path.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(path)
                    .map_err(|e| format!("create backup root {}: {e}", path.display()))?;
            }
            #[cfg(not(unix))]
            {
                std::fs::create_dir(path)
                    .map_err(|e| format!("create backup root {}: {e}", path.display()))?;
            }
            Ok(())
        }
        Err(err) => Err(format!("stat backup root {}: {err}", path.display())),
    }
}

fn create_private_dir_strict(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|e| format!("create backup cut dir {}: {e}", path.display()))
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(path)
            .map_err(|e| format!("create backup cut dir {}: {e}", path.display()))
    }
}

fn copy_private_file(src: &Path, dst: &Path) -> Result<u64, String> {
    let meta = std::fs::symlink_metadata(src)
        .map_err(|e| format!("stat backup source {}: {e}", src.display()))?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "backup source {} must be a regular file",
            src.display()
        ));
    }
    let mut reader = std::fs::File::open(src)
        .map_err(|e| format!("open backup source {}: {e}", src.display()))?;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut writer = opts
        .open(dst)
        .map_err(|e| format!("create backup file {}: {e}", dst.display()))?;
    let copied = std::io::copy(&mut reader, &mut writer)
        .map_err(|e| format!("copy backup file {}: {e}", dst.display()))?;
    writer
        .sync_all()
        .map_err(|e| format!("fsync backup file {}: {e}", dst.display()))?;
    Ok(copied)
}

fn cleanup_snapshot_dir(cluster_dir: &Path, cut_id: &str) -> Result<bool, String> {
    validate_cut_id(cut_id)?;
    let backups_root = cluster_dir.join(BACKUPS_DIR_NAME);
    let snap_dir = backups_root.join(cut_id);
    match std::fs::symlink_metadata(&snap_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!(
                    "refusing to clean non-directory backup path {}",
                    snap_dir.display()
                ));
            }
            std::fs::remove_dir_all(&snap_dir)
                .map_err(|e| format!("remove backup snapshot {}: {e}", snap_dir.display()))?;
            let _ = RealFs::default().sync_dir(&backups_root);
            Ok(true)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(format!(
            "stat backup snapshot {}: {err}",
            snap_dir.display()
        )),
    }
}

struct UnfreezeGuard<'a> {
    runtime: &'a ClusterRuntime,
    cut_id: String,
    nodes: Vec<u64>,
    released: bool,
}

impl<'a> UnfreezeGuard<'a> {
    fn new(runtime: &'a ClusterRuntime, cut_id: String, nodes: Vec<u64>) -> Self {
        Self {
            runtime,
            cut_id,
            nodes,
            released: false,
        }
    }

    fn unfreeze_now(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let req = BackupRpcRequest::UnfreezePrimary {
            cut_id: self.cut_id.clone(),
        };
        let _ = self.runtime.fanout_backup_rpc(&self.nodes, &req);
    }
}

impl Drop for UnfreezeGuard<'_> {
    fn drop(&mut self) {
        self.unfreeze_now();
    }
}

impl ClusterRuntime {
    pub(crate) fn handle_backup_snapshot_rpc(
        &self,
        _peer: u64,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        let req: BackupRpcRequest = crate::control_plane::socket::parse(body)?;
        let reply = self.execute_local_backup_rpc(req);
        peer_rpc::reply(reply).map_err(|e| e.to_string())
    }

    fn execute_local_backup_rpc(&self, req: BackupRpcRequest) -> Result<BackupRpcReply, String> {
        let Some(product) = &self.product else {
            return Err("online backup requires multi-process product mode".into());
        };
        let my_id = product.rpc.id;
        let Some(node) = self.nodes.get(&NodeId(my_id)) else {
            return Err("online backup RPC must target a storage node".into());
        };
        match req {
            BackupRpcRequest::Prepare => {
                if self
                    .config
                    .cluster_dir
                    .join("tablet-genesis-pending")
                    .exists()
                {
                    return Err(
                        "bootstrap or genesis marker present; refusing online backup".into(),
                    );
                }
                let mut pool = self.exclusive_pool(node)?;
                pool.checkpoint_for_backup_prepare()
                    .map_err(|e| format!("prepare backup checkpoint on node-{my_id}: {e}"))?;
                Ok(BackupRpcReply::Prepared)
            }
            BackupRpcRequest::FreezePrimary { cut_id, lease_ms } => {
                validate_cut_id(&cut_id)?;
                let clamped_ms = lease_ms.clamp(MIN_FREEZE_LEASE_MS, MAX_FREEZE_LEASE_MS);
                product
                    .writes
                    .freeze_for_backup(&cut_id, Duration::from_millis(clamped_ms))
                    .map_err(|e| e.message)?;
                let primary_commits = node.pool.read().primary_commit_watermarks();
                Ok(BackupRpcReply::Frozen { primary_commits })
            }
            BackupRpcRequest::CaptureSnapshot {
                cut_id,
                primary_commits,
            } => {
                validate_cut_id(&cut_id)?;
                let cluster_dir = &self.config.cluster_dir;
                if cluster_dir.join("tablet-genesis-pending").exists() {
                    return Err(
                        "bootstrap or genesis marker present; refusing online backup".into(),
                    );
                }
                let backups_root = cluster_dir.join(BACKUPS_DIR_NAME);
                let snap_dir = backups_root.join(&cut_id);
                {
                    let _op = product.backup_op_lock.lock();
                    ensure_private_dir(&backups_root)?;
                    create_private_dir_strict(&snap_dir)?;
                }

                let capture_result = (|| -> Result<NodeBackupReceipt, String> {
                    let hints: Vec<(TabletId, Epoch, TabletSeq)> = primary_commits
                        .iter()
                        .map(|&(tid, ep, seq)| (TabletId(tid), Epoch(ep), TabletSeq(seq)))
                        .collect();
                    let store_dest = snap_dir.join(format!("node-{my_id}"));
                    let OnlineSnapshotSummary {
                        mut files,
                        mut bytes,
                        tablets,
                        published_files: _,
                    } = {
                        let mut pool = self.exclusive_pool(node)?;
                        pool.capture_online_snapshot(&store_dest, &hints)
                            .map_err(|e| format!("capture tablet snapshot on node-{my_id}: {e}"))?
                    };

                    for name in ["tablet-enrolled", "tablet-identity.json", "raft-state.json"] {
                        let copied =
                            copy_private_file(&cluster_dir.join(name), &snap_dir.join(name))?;
                        files = files.saturating_add(1);
                        bytes = bytes.saturating_add(copied);
                    }
                    let joins_src = cluster_dir.join("tablet-joins.json");
                    if joins_src.exists() {
                        let copied =
                            copy_private_file(&joins_src, &snap_dir.join("tablet-joins.json"))?;
                        files = files.saturating_add(1);
                        bytes = bytes.saturating_add(copied);
                    }
                    RealFs::default()
                        .sync_dir(&snap_dir)
                        .map_err(|e| format!("sync snapshot dir {}: {e}", snap_dir.display()))?;
                    RealFs::default()
                        .sync_dir(&backups_root)
                        .map_err(|e| format!("sync backup root {}: {e}", backups_root.display()))?;

                    let abs_dir: PathBuf =
                        std::fs::canonicalize(&snap_dir).unwrap_or_else(|_| snap_dir.clone());
                    Ok(NodeBackupReceipt {
                        node_id: my_id,
                        snapshot_dir: abs_dir.display().to_string(),
                        files,
                        bytes,
                        tablets: tablets
                            .into_iter()
                            .map(|t| BackupTabletReceipt {
                                tablet_id: t.tablet_id,
                                epoch: t.epoch,
                                role: t.role.to_owned(),
                                durable_seq: t.durable_seq,
                                committed_seq: t.committed_seq,
                                checkpoint_cut_seq: t.checkpoint_cut_seq,
                            })
                            .collect(),
                    })
                })();

                match capture_result {
                    Ok(receipt) => Ok(BackupRpcReply::Captured(receipt)),
                    Err(err) => {
                        // Only remove the directory that THIS invocation exclusively created
                        // via `create_private_dir_strict`, serialized under `backup_op_lock`.
                        let _op = product.backup_op_lock.lock();
                        if let Ok(meta) = std::fs::symlink_metadata(&snap_dir) {
                            if !meta.file_type().is_symlink() && meta.is_dir() {
                                let _ = std::fs::remove_dir_all(&snap_dir);
                                let _ = RealFs::default().sync_dir(&backups_root);
                            }
                        }
                        Err(err)
                    }
                }
            }
            BackupRpcRequest::UnfreezePrimary { cut_id } => {
                validate_cut_id(&cut_id)?;
                product.writes.unfreeze_for_backup(&cut_id);
                Ok(BackupRpcReply::Unfrozen)
            }
            BackupRpcRequest::CleanupSnapshot { cut_id } => {
                let _op = product.backup_op_lock.lock();
                let removed = cleanup_snapshot_dir(&self.config.cluster_dir, &cut_id)?;
                Ok(BackupRpcReply::Cleaned { removed })
            }
            BackupRpcRequest::MetadataFreezeV2 { owner, lease_ms } => {
                let clamped = lease_ms.clamp(MIN_FREEZE_LEASE_MS, MAX_FREEZE_LEASE_MS);
                let snap = self
                    .freeze_local_metadata(&owner, Instant::now() + Duration::from_millis(clamped))?;
                Ok(BackupRpcReply::MetadataFrozenV2(snap))
            }
            BackupRpcRequest::MetadataReadAllV2 { owner } => {
                if !self.metadata_gate.is_frozen_by(&owner) {
                    return Err(format!(
                        "metadata read rejected: metadata gate not frozen by owner ({owner})"
                    ));
                }
                Ok(BackupRpcReply::MetadataAllV2 {
                    by_scope: self.local_all_metadata(),
                })
            }
            BackupRpcRequest::MetadataControlledApplyV2 {
                owner,
                scope,
                families,
            } => {
                self.apply_local_metadata_controlled(&owner, ScopeId(scope), &families)?;
                Ok(BackupRpcReply::MetadataAppliedV2)
            }
            BackupRpcRequest::MetadataUnfreezeV2 { owner } => {
                let released = self.unfreeze_local_metadata(&owner);
                Ok(BackupRpcReply::MetadataUnfrozenV2 { released })
            }
        }
    }

    fn active_backup_storage_nodes(&self) -> Result<Vec<u64>, ClusterHttpError> {
        let Some(product) = &self.product else {
            return Err(ClusterHttpError::bad_data(
                "online backup requires multi-process product mode",
            ));
        };
        let status = self.cluster_status_json();
        let mut nodes: Vec<u64> = status["raft"]["storage_nodes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_u64)
            .collect();
        if nodes.is_empty() {
            let removed: BTreeSet<u64> = status["raft"]["removed_nodes"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_u64)
                .collect();
            nodes = product
                .rpc
                .addresses()
                .into_keys()
                .filter(|id| !removed.contains(id))
                .collect();
        }
        nodes.sort_unstable();
        nodes.dedup();
        if nodes.is_empty() {
            return Err(ClusterHttpError::unavailable(
                "no active storage nodes available for online backup",
            ));
        }
        Ok(nodes)
    }

    fn call_node_backup_rpc(
        &self,
        target: u64,
        req: &BackupRpcRequest,
    ) -> Result<BackupRpcReply, String> {
        let Some(product) = &self.product else {
            return Err("online backup requires multi-process product mode".into());
        };
        if target == product.rpc.id && self.nodes.contains_key(&NodeId(target)) {
            return self.execute_local_backup_rpc(req.clone());
        }
        product
            .rpc
            .call(target, peer_rpc::BACKUP_SNAPSHOT, req)
            .map_err(|e| format!("node-{target}: {e}"))
    }

    pub(crate) fn fanout_backup_rpc(
        &self,
        nodes: &[u64],
        req: &BackupRpcRequest,
    ) -> Vec<(u64, Result<BackupRpcReply, String>)> {
        std::thread::scope(|scope| {
            let handles: Vec<_> = nodes
                .iter()
                .copied()
                .map(|nid| scope.spawn(move || (nid, self.call_node_backup_rpc(nid, req))))
                .collect();
            handles
                .into_iter()
                .map(|h| match h.join() {
                    Ok(res) => res,
                    Err(_) => (0, Err("backup RPC worker panicked".into())),
                })
                .collect()
        })
    }

    pub(crate) fn execute_online_backup_cut(
        &self,
        requested_cut_id: Option<String>,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let cut_id = match requested_cut_id {
            Some(id) => {
                validate_cut_id(&id).map_err(ClusterHttpError::bad_data)?;
                id
            }
            None => default_cut_id(),
        };
        let nodes = self.active_backup_storage_nodes()?;

        // Phase 1: preflight & warm-up checkpoint across all active storage nodes.
        for (nid, res) in self.fanout_backup_rpc(&nodes, &BackupRpcRequest::Prepare) {
            if let Err(err) = res {
                return Err(ClusterHttpError::unavailable(format!(
                    "backup prepare failed on node-{nid}: {err}"
                )));
            }
        }

        // Phase 2a: freeze new primary write groups across all storage nodes and gather
        // authoritative primary committed watermarks. RAII guard guarantees unfreeze on any exit.
        let freeze_started = Instant::now();
        let mut unfreeze_guard = UnfreezeGuard::new(self, cut_id.clone(), nodes.clone());
        let freeze_req = BackupRpcRequest::FreezePrimary {
            cut_id: cut_id.clone(),
            lease_ms: DEFAULT_FREEZE_LEASE_MS,
        };
        let mut primary_commits = Vec::new();
        for (nid, res) in self.fanout_backup_rpc(&nodes, &freeze_req) {
            match res {
                Ok(BackupRpcReply::Frozen {
                    primary_commits: local,
                }) => primary_commits.extend(local),
                Ok(other) => {
                    return Err(ClusterHttpError::internal(format!(
                        "unexpected freeze reply from node-{nid}: {other:?}"
                    )));
                }
                Err(err) => {
                    return Err(ClusterHttpError::unavailable(format!(
                        "backup freeze failed on node-{nid}: {err}"
                    )));
                }
            }
        }

        // Phase 2b: capture aligned per-node snapshots concurrently while writes are quiesced.
        let capture_req = BackupRpcRequest::CaptureSnapshot {
            cut_id: cut_id.clone(),
            primary_commits,
        };
        let mut receipts = Vec::with_capacity(nodes.len());
        let mut capture_err: Option<String> = None;
        for (nid, res) in self.fanout_backup_rpc(&nodes, &capture_req) {
            match res {
                Ok(BackupRpcReply::Captured(receipt)) => receipts.push(receipt),
                Ok(other) => {
                    capture_err.get_or_insert_with(|| {
                        format!("unexpected capture reply from node-{nid}: {other:?}")
                    });
                }
                Err(err) => {
                    capture_err.get_or_insert_with(|| {
                        format!("backup capture failed on node-{nid}: {err}")
                    });
                }
            }
        }

        // Phase 2c: immediately unfreeze primary writes before error cleanup or response encoding.
        unfreeze_guard.unfreeze_now();
        let freeze_ms = freeze_started.elapsed().as_millis() as u64;

        if let Some(err) = capture_err {
            // B3 stop-loss: NEVER fan out public-ID CleanupSnapshot rollback across all nodes,
            // because another completed or concurrent cut may own `<backups>/<cut_id>`.
            // Each node already cleaned up only a directory it exclusively created on local error.
            return Err(ClusterHttpError::unavailable(err));
        }

        receipts.sort_by_key(|r| r.node_id);
        let captured_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        tracing::info!(
            cut_id = %cut_id,
            nodes = receipts.len(),
            freeze_ms,
            "completed online consistent backup cut"
        );
        Ok(serde_json::json!({
            "cut_id": cut_id,
            "captured_at_ms": captured_at_ms,
            "freeze_ms": freeze_ms,
            "nodes": receipts,
        }))
    }

    pub(crate) fn cleanup_online_backup(
        &self,
        cut_id: String,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        validate_cut_id(&cut_id).map_err(ClusterHttpError::bad_data)?;
        let nodes = self.active_backup_storage_nodes()?;
        let req = BackupRpcRequest::CleanupSnapshot {
            cut_id: cut_id.clone(),
        };
        let mut cleaned = Vec::new();
        for (nid, res) in self.fanout_backup_rpc(&nodes, &req) {
            match res {
                Ok(BackupRpcReply::Cleaned { removed }) => {
                    cleaned.push(serde_json::json!({ "node_id": nid, "removed": removed }));
                }
                Ok(other) => {
                    return Err(ClusterHttpError::internal(format!(
                        "unexpected cleanup reply from node-{nid}: {other:?}"
                    )));
                }
                Err(err) => {
                    return Err(ClusterHttpError::unavailable(format!(
                        "backup cleanup failed on node-{nid}: {err}"
                    )));
                }
            }
        }
        Ok(serde_json::json!({
            "cut_id": cut_id,
            "nodes": cleaned,
        }))
    }
}

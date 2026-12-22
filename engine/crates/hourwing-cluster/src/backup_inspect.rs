// SPDX-License-Identifier: Apache-2.0
//! Strictly read-only offline backup node inspector (`hourwing backup-inspect --node-dir DIR`).
//!
//! Validates a single storage node's backup payload directory without writing to disk,
//! truncating WAL tails, acquiring process locks, or starting Raft:
//! - Verifies `tablet-enrolled`, `tablet-identity.json`, absence of `tablet-genesis-pending`.
//! - Parses `raft-state.json` via [`crate::control_plane::inspect_raft_state_file_for_backup`]
//!   and emits the canonical cut point `K` and expected tablet table.
//! - Inspects `node-<id>/` via [`hourwing_tablet_store::inspect_store_readonly`], checking
//!   V1/V2 MANIFEST, live catalog packs, L0/L1 part checksums, WAL frame CRCs (rejecting torn
//!   tails), file reference closure, and post-WAL actual tablet watermarks/epochs/roles.

use crate::control_plane::{
    inspect_raft_state_file_for_backup, BackupCutPointK, BackupExpectedTablet,
};
use crate::peer_addr::PeerAddr;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Deserialize)]
struct DiskManifestInspect {
    cluster: String,
    peers: BTreeMap<u64, PeerAddr>,
    tablets: u16,
}

#[derive(Deserialize)]
struct DiskIdentityInspect {
    format: u32,
    node: u64,
    manifest: DiskManifestInspect,
}

/// Actual per-tablet state recovered read-only from `MANIFEST` + WAL in `node-<id>/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectedActualTablet {
    pub scope_group: u32,
    pub tablet_id: u64,
    pub epoch: u64,
    pub fenced_epoch: u64,
    pub role: String,
    pub durable_seq: u64,
    pub committed_seq: u64,
    pub checkpoint_cut_seq: u64,
}

/// Complete JSON output of `hourwing backup-inspect --node-dir DIR`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupNodeInspection {
    pub format: String,
    pub node_id: u64,
    pub cluster_name: String,
    pub tablets: u16,
    pub rf: u8,
    pub genesis_peers: BTreeMap<u64, String>,
    pub cut_point: BackupCutPointK,
    pub cut_point_sha256: String,
    pub expected_tablets: Vec<BackupExpectedTablet>,
    pub expected_tablets_sha256: String,
    pub actual_tablets: Vec<InspectedActualTablet>,
    pub manifest_seq: u64,
    pub is_v2_catalog: bool,
    pub active_wal_segment_seq: u64,
    pub closed_wal_segments: Vec<u64>,
    pub referenced_store_files: Vec<String>,
    pub has_cluster_meta: bool,
    pub cluster_meta_sha256: Option<String>,
}

fn ensure_regular_non_symlink(path: &Path) -> Result<(), String> {
    let meta = std::fs::symlink_metadata(path)
        .map_err(|e| format!("stat {}: {e}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(format!(
            "{} must be a regular non-symlink file",
            path.display()
        ));
    }
    Ok(())
}

/// Performs a strictly read-only inspection of one backed-up storage node directory
/// (containing `tablet-enrolled`, `tablet-identity.json`, `raft-state.json`, optional
/// `tablet-joins.json` / `cluster_meta.json`, and `node-<id>/`).
pub fn inspect_backup_node_dir(node_dir: &Path) -> Result<BackupNodeInspection, String> {
    let dir_meta = std::fs::symlink_metadata(node_dir)
        .map_err(|e| format!("stat {}: {e}", node_dir.display()))?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return Err(format!(
            "backup node path {} must be a real non-symlink directory",
            node_dir.display()
        ));
    }
    if std::fs::symlink_metadata(node_dir.join("tablet-genesis-pending")).is_ok() {
        return Err(
            "tablet-genesis-pending marker present; backup was taken before bootstrap finished"
                .into(),
        );
    }

    let enrolled_path = node_dir.join("tablet-enrolled");
    ensure_regular_non_symlink(&enrolled_path)?;
    let enrolled = std::fs::read(&enrolled_path)
        .map_err(|e| format!("read {}: {e}", enrolled_path.display()))?;
    if enrolled != b"hourwing-tablet-v1\n" {
        return Err("invalid tablet-enrolled marker contents".into());
    }

    let id_path = node_dir.join("tablet-identity.json");
    ensure_regular_non_symlink(&id_path)?;
    let id_bytes =
        std::fs::read(&id_path).map_err(|e| format!("read {}: {e}", id_path.display()))?;
    let disk_id: DiskIdentityInspect = serde_json::from_slice(&id_bytes)
        .map_err(|e| format!("parse {}: {e}", id_path.display()))?;
    if disk_id.format != 1 || disk_id.node == 0 || disk_id.manifest.cluster.trim().is_empty() {
        return Err("invalid tablet-identity.json format, node ID, or cluster name".into());
    }
    if disk_id.manifest.peers.is_empty() {
        return Err("tablet-identity.json has empty genesis peers".into());
    }

    let genesis_peers: BTreeMap<u64, String> = disk_id
        .manifest
        .peers
        .iter()
        .map(|(&id, addr)| (id, addr.to_string()))
        .collect();

    let raft_path = node_dir.join("raft-state.json");
    ensure_regular_non_symlink(&raft_path)?;
    let raft = inspect_raft_state_file_for_backup(
        &raft_path,
        &disk_id.manifest.cluster,
        disk_id.manifest.tablets,
        &genesis_peers,
    )?;

    let store_dir = node_dir.join(format!("node-{}", disk_id.node));
    let store = hourwing_tablet_store::inspect_store_readonly(&store_dir)
        .map_err(|e| format!("inspect tablet store {}: {e}", store_dir.display()))?;
    if !store.extra_files.is_empty() {
        return Err(format!(
            "unexpected unreferenced files in {}: {:?}",
            store_dir.display(),
            store.extra_files
        ));
    }

    // Validate optional cluster_meta.json if present.
    let meta_path = node_dir.join("cluster_meta.json");
    let (has_cluster_meta, cluster_meta_sha256) = match std::fs::symlink_metadata(&meta_path) {
        Ok(m) => {
            if m.file_type().is_symlink() || !m.file_type().is_file() {
                return Err("cluster_meta.json must be a regular non-symlink file".into());
            }
            let bytes = std::fs::read(&meta_path)
                .map_err(|e| format!("read {}: {e}", meta_path.display()))?;
            let val: serde_json::Value = serde_json::from_slice(&bytes)
                .map_err(|e| format!("parse {}: {e}", meta_path.display()))?;
            if !val.is_object() {
                return Err("cluster_meta.json must be a JSON object".into());
            }
            (true, Some(crate::peer_tls::sha256_hex(&bytes)))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => (false, None),
        Err(err) => return Err(format!("stat {}: {err}", meta_path.display())),
    };

    // Validate top-level file allowlist in node_dir (no unexpected files or symlinks).
    let expected_store_name = format!("node-{}", disk_id.node);
    for entry in
        std::fs::read_dir(node_dir).map_err(|e| format!("read_dir {}: {e}", node_dir.display()))?
    {
        let entry = entry.map_err(|e| format!("read_dir entry: {e}"))?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| "non-UTF-8 entry name in backup node directory".to_owned())?;
        if name == expected_store_name {
            continue;
        }
        if !matches!(
            name.as_str(),
            "tablet-enrolled"
                | "tablet-identity.json"
                | "raft-state.json"
                | "tablet-joins.json"
                | "cluster_meta.json"
        ) {
            return Err(format!(
                "unexpected file or directory '{name}' in backup node payload"
            ));
        }
        ensure_regular_non_symlink(&entry.path())?;
    }

    let scope_by_tablet: BTreeMap<u64, u32> = raft
        .expected_tablets
        .iter()
        .map(|t| (t.tablet_id, t.scope_group))
        .collect();
    let actual_tablets = store
        .tablets
        .into_iter()
        .map(|t| InspectedActualTablet {
            scope_group: scope_by_tablet.get(&t.tablet_id).copied().unwrap_or(0),
            tablet_id: t.tablet_id,
            epoch: t.epoch,
            fenced_epoch: t.fenced_epoch,
            role: t.role.to_owned(),
            durable_seq: t.durable_seq,
            committed_seq: t.committed_seq,
            checkpoint_cut_seq: t.checkpoint_cut_seq,
        })
        .collect();

    Ok(BackupNodeInspection {
        format: "hourwing-backup-inspect-v2".to_owned(),
        node_id: disk_id.node,
        cluster_name: disk_id.manifest.cluster,
        tablets: disk_id.manifest.tablets,
        rf: raft.rf,
        genesis_peers,
        cut_point: raft.cut_point,
        cut_point_sha256: raft.cut_point_sha256,
        expected_tablets: raft.expected_tablets,
        expected_tablets_sha256: raft.expected_tablets_sha256,
        actual_tablets,
        manifest_seq: store.manifest_seq,
        is_v2_catalog: store.is_v2_catalog,
        active_wal_segment_seq: store.active_wal_segment_seq,
        closed_wal_segments: store.closed_wal_segments,
        referenced_store_files: store.referenced_files,
        has_cluster_meta,
        cluster_meta_sha256,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inspect_backup_node_dir_rejects_genesis_pending_and_missing_files() {
        let tmp = tempfile::tempdir().unwrap();
        let node_dir = tmp.path().join("node-1");
        std::fs::create_dir(&node_dir).unwrap();
        std::fs::write(node_dir.join("tablet-genesis-pending"), b"pending\n").unwrap();
        let err = inspect_backup_node_dir(&node_dir).unwrap_err();
        assert!(err.contains("tablet-genesis-pending"), "err={err}");

        std::fs::remove_file(node_dir.join("tablet-genesis-pending")).unwrap();
        assert!(inspect_backup_node_dir(&node_dir).is_err());
    }
}

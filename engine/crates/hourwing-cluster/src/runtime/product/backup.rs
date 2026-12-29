// SPDX-License-Identifier: Apache-2.0
//! V2 online consistent cluster backup cut (`RPC 37`, `backups-v2/<cut_id>/`).
//!
//! Coordinates a consistent cluster-wide cut across all active storage nodes `N`:
//! 1. `ProbeCapabilitiesV2`: fail-closed V2 capability & TLS CA/leaf fingerprint check (zero side effects).
//! 2. `ReserveV2`: exclusive `backups-v2/<cut_id>` mkdir + `owner.json` fsync + monotonic non-reopenable
//!    write-freeze generation + warm-up L0 checkpoint.
//! 3. Leader `ProposalAdmissionGate::close_and_drain` + `write_blank()` barrier `L` -> `K0`.
//! 4. `FreezeV2`: all nodes settle at `L`, verify `K0`, pause maintenance/retention, freeze `cluster_meta.json`,
//!    freeze primary writes (`Reserved -> Frozen`), and report authoritative primary watermarks -> Event `T`.
//! 5. `HintsChunkV2`: per-node local secondary hints sharded strictly below the 64 KiB RPC 37 frame bound
//!    (supports 4096+ tablets with 64-bit sequence numbers).
//! 6. `CaptureV2`: strict secondary hint validation/advance, L0 checkpoint, published-file copy/hard-link,
//!    durable Raft image export and archived `raft-state.json` re-inspection (`K_file == K0`),
//!    transition `Frozen -> Captured`.
//! 7. `CheckV2`: issued ONLY after ALL nodes finish `CaptureV2`; proves every node's freeze stayed
//!    continuously active from `T` through the cluster's last `Capture` (`Captured -> Checked`, `K1 == K0`)
//!    and leader `verify_backup_barrier` (ReadIndex + term + gate + `L` unchanged).
//! 8. `ReleaseV2`: RAII-guaranteed immediate unfreeze of writes, metadata, maintenance, and catalog barrier
//!    BEFORE post-unfreeze streaming SHA-256 hashing.
//! 9. `FinalizeV2` / `FinalizeStatusV2`: async per-node streaming SHA-256 + atomic `complete.json` publish
//!    (outside `payload/`, non-self-hashed), polled idempotently by `attempt` until full `V2CutReceipt`.
//! 10. `AbortV2` / `CleanupV2`: owner/nonce/inode/symlink-verified atomic trash-move + unlink strictly
//!     for the exact receipt nodes `N`. Legacy V1 RPC/HTTP stages are explicitly rejected (no silent fallback).
//!
//! Set `HOURWING_BACKUP_V2_METRICS=1` at startup to expose process-local observations on `/metrics`.

mod metrics;

use super::*;
use crate::control_plane::{
    canonical_domain_sha256, inspect_raft_state_file_for_backup, BackupCutLogId, BackupCutPointK,
    BackupExpectedTablet, BackupRaftInspection,
};
use crate::peer_rpc;
use hourwing_faultfs::{Fs, RealFs};
use hourwing_tablet_store::{OnlineSnapshotSummary, PublishedSnapshotFile};
use rand::rngs::OsRng;
use rand::RngCore;
use std::cell::Cell;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_FREEZE_LEASE_MS: u64 = 5_000;
const MIN_FREEZE_LEASE_MS: u64 = 500;
const MAX_FREEZE_LEASE_MS: u64 = 15_000;
const BACKUPS_V1_DIR_NAME: &str = "backups";
const BACKUPS_V2_DIR_NAME: &str = "backups-v2";
const TRASH_DIR_NAME: &str = ".trash";
const PAYLOAD_DIR_NAME: &str = "payload";
const OWNER_FILE_NAME: &str = "owner.json";
const COMPLETE_FILE_NAME: &str = "complete.json";
const COMPLETE_TMP_FILE_NAME: &str = "complete.json.tmp";
const BACKUP_PROTOCOL_V2: u16 = 2;
const V2_RECEIPT_FORMAT: &str = "hourwing-online-v2";
const V2_OWNER_FORMAT: &str = "hourwing-online-v2-owner";
const V2_NODE_COMPLETE_FORMAT: &str = "hourwing-online-v2-node-complete";
/// Maximum secondary hints per `HintsChunkV2` frame. Each `(u64, u64, u64)` encodes in <= 66 bytes
/// of JSON even for `u64::MAX`, so 512 hints encode in <= 35 KiB, well below RPC 37's 64 KiB cap.
pub(crate) const MAX_HINTS_PER_CHUNK: usize = 512;
const STREAM_HASH_BUF_BYTES: usize = 256 * 1024;
const MAX_RETAINED_SESSIONS: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupCleanupNodeOwner {
    pub node_id: u64,
    pub nonce: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupOwnerFile {
    pub format: String,
    pub cut_id: String,
    pub attempt: String,
    pub node_id: u64,
    pub nonce: String,
    pub coordinator_node_id: u64,
    pub created_at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupTabletReceiptV2 {
    pub scope_group: u32,
    pub tablet_id: u64,
    pub epoch: u64,
    pub fenced_epoch: u64,
    pub role: String,
    pub durable_seq: u64,
    pub committed_seq: u64,
    pub checkpoint_cut_seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackupCompleteFileEntry {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeCompleteManifestV2 {
    pub format: String,
    pub cut_id: String,
    pub attempt: String,
    pub node_id: u64,
    pub owner_nonce: String,
    pub generation: u64,
    pub cut_point: BackupCutPointK,
    pub cut_point_sha256: String,
    pub ca_sha256: String,
    pub leaf_spki_sha256: String,
    pub metadata_snapshot: crate::runtime::metadata::MetadataFreezeSnapshot,
    pub tablets: Vec<BackupTabletReceiptV2>,
    pub tablet_table_sha256: String,
    pub files: Vec<BackupCompleteFileEntry>,
    pub total_files: usize,
    pub total_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeCapturedSummaryV2 {
    pub node_id: u64,
    pub generation: u64,
    pub snapshot_dir: String,
    pub cut_point_sha256: String,
    pub files: usize,
    pub bytes: u64,
    pub tablets: Vec<BackupTabletReceiptV2>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeFinalizedSummaryV2 {
    pub node_id: u64,
    pub snapshot_dir: String,
    pub complete_sha256: String,
    pub files: usize,
    pub bytes: u64,
    pub tablet_table_sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReceiptNodeV2 {
    pub node_id: u64,
    pub snapshot_dir: String,
    pub generation: u64,
    pub cut_point_sha256: String,
    pub owner: BackupCleanupNodeOwner,
    pub complete_sha256: String,
    pub files: usize,
    pub bytes: u64,
    pub tablet_table_sha256: String,
    pub has_cluster_meta: bool,
    pub cluster_meta_sha256: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CutReceiptV2 {
    pub format: String,
    pub cut_id: String,
    pub attempt: String,
    pub cluster: String,
    pub cluster_identity_sha256: String,
    pub source_ca_sha256: String,
    pub source_leaf_spki_sha256_by_node: BTreeMap<u64, String>,
    pub rf: u8,
    pub cut_point: BackupCutPointK,
    pub cut_point_sha256: String,
    pub leader_node_id: u64,
    pub leader_term: u64,
    pub t_observed_ms: u64,
    pub unfrozen_at_ms: u64,
    pub completed_at_ms: u64,
    pub freeze_ms: u64,
    pub check_passed: bool,
    pub expected_tablets_sha256: String,
    pub nodes: Vec<ReceiptNodeV2>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub(crate) enum BackupRpcRequest {
    // Legacy V1 tags kept only to recognize and reject with a clear V2 upgrade error.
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

    // Approved RPC 37 V2 phase tags (§6).
    ProbeCapabilitiesV2,
    ReserveV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
        coordinator_node_id: u64,
        lease_ms: u64,
    },
    BarrierV2 {
        cut_id: String,
        attempt: String,
        lease_ms: u64,
    },
    FreezeV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
        generation: u64,
        expected_barrier_log_id: BackupCutLogId,
        expected_cut_point_sha256: String,
        lease_ms: u64,
    },
    HintsChunkV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
        generation: u64,
        chunk_index: u32,
        total_chunks: u32,
        hints_sha256: String,
        hints: Vec<(u64, u64, u64)>,
    },
    CaptureV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
        generation: u64,
        expected_hints_sha256: String,
        expected_cut_point_sha256: String,
    },
    CheckV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
        generation: u64,
        expected_cut_point_sha256: String,
    },
    ReleaseV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
        generation: Option<u64>,
    },
    FinalizeV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
        generation: u64,
    },
    FinalizeStatusV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
    },
    AbortV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
    },
    CleanupV2 {
        cut_id: String,
        attempt: String,
        nonce: String,
    },

    // Gateway / follower -> leader V2 coordination forwarding.
    CoordinateCutV2 {
        cut_id: Option<String>,
        wait_ms: Option<u64>,
    },
    CoordinateStatusV2 {
        attempt: String,
    },
    CoordinateCleanupV2 {
        cut_id: String,
        attempt: String,
        nodes: Vec<BackupCleanupNodeOwner>,
    },

    // Metadata freeze & controlled backfill for M2 founding-majority protection (§3.3, §6.2).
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
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum BackupRpcReply {
    CapabilitiesV2 {
        protocol_version: u16,
        node_id: u64,
        ca_sha256: String,
        leaf_spki_sha256: String,
        max_hints_frame_bytes: usize,
    },
    ReservedV2 {
        node_id: u64,
        generation: u64,
        remaining_ms: u64,
        snapshot_dir: String,
        ca_sha256: String,
        leaf_spki_sha256: String,
    },
    BarrierAcquiredV2 {
        leader_node_id: u64,
        leader_term: u64,
        barrier_log_id: BackupCutLogId,
        cut_point: BackupCutPointK,
        cut_point_sha256: String,
        expected_tablets_sha256: String,
        rf: u8,
        active_node_ids: Vec<u64>,
    },
    FrozenV2 {
        node_id: u64,
        generation: u64,
        remaining_ms: u64,
        cut_point_sha256: String,
        primary_commits: Vec<(u64, u64, u64)>,
        metadata_snapshot: crate::runtime::metadata::MetadataFreezeSnapshot,
    },
    HintsAckV2 {
        received_chunks: u32,
        complete: bool,
    },
    CapturedV2(NodeCapturedSummaryV2),
    CheckedV2 {
        node_id: u64,
        generation: u64,
        cut_point_sha256: String,
        remaining_ms: u64,
    },
    ReleasedV2 {
        released: bool,
    },
    FinalizePendingV2 {
        attempt: String,
    },
    FinalizeCompleteV2(NodeFinalizedSummaryV2),
    FinalizeFailedV2 {
        error: String,
    },
    AbortedV2 {
        removed: bool,
    },
    CleanedV2 {
        removed: bool,
    },
    CoordinatedV2(serde_json::Value),

    MetadataFrozenV2(crate::runtime::metadata::MetadataFreezeSnapshot),
    MetadataAllV2 {
        #[serde(with = "metadata_scope_map_serde")]
        by_scope: BTreeMap<u32, crate::runtime::metadata::Families>,
    },
    MetadataAppliedV2,
    MetadataUnfrozenV2 {
        released: bool,
    },
}

// Serde buffers internally tagged replies before decoding them. At that point JSON
// object keys are strings, so the usual JSON decoder for integer map keys is bypassed.
mod metadata_scope_map_serde {
    use super::BTreeMap;
    use crate::runtime::metadata::Families;
    use serde::de::{self, Deserializer, MapAccess, Visitor};
    use serde::ser::Serializer;
    use serde::Serialize;
    use std::fmt;

    fn parse_canonical_u32_key(key: &str) -> Result<u32, String> {
        if key.is_empty() || !key.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!(
                "invalid scope key {key:?}: expected canonical base-10 u32 string"
            ));
        }
        if key.len() > 1 && key.starts_with('0') {
            return Err(format!(
                "non-canonical scope key alias {key:?}: leading zeros are rejected"
            ));
        }
        key.parse::<u32>()
            .map_err(|_| format!("out-of-range scope key {key:?}: exceeds u32::MAX"))
    }

    pub(super) fn serialize<S>(
        map: &BTreeMap<u32, Families>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        map.serialize(serializer)
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<BTreeMap<u32, Families>, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ScopeMapVisitor;

        impl<'de> Visitor<'de> for ScopeMapVisitor {
            type Value = BTreeMap<u32, Families>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map of canonical base-10 u32 scope keys to metric families")
            }

            fn visit_map<A>(self, mut access: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut out = BTreeMap::new();
                while let Some((raw_key, families)) = access.next_entry::<String, Families>()? {
                    let scope = parse_canonical_u32_key(&raw_key).map_err(de::Error::custom)?;
                    if out.insert(scope, families).is_some() {
                        return Err(de::Error::custom(format!(
                            "duplicate scope key {scope} in metadata_all_v2.by_scope"
                        )));
                    }
                }
                Ok(out)
            }
        }

        deserializer.deserialize_map(ScopeMapVisitor)
    }
}

// ===========================================================================
// Per-node & Coordinator V2 Session State
// ===========================================================================

#[derive(Clone, Debug)]
struct ShardedHintsAssembler {
    total_chunks: u32,
    expected_sha256: String,
    received: BTreeMap<u32, Vec<(u64, u64, u64)>>,
    assembled: Option<Vec<(u64, u64, u64)>>,
}

impl ShardedHintsAssembler {
    fn new(total_chunks: u32, expected_sha256: String) -> Result<Self, String> {
        if total_chunks == 0 || total_chunks > 1024 {
            return Err(format!("invalid hints total_chunks: {total_chunks}"));
        }
        Ok(Self {
            total_chunks,
            expected_sha256,
            received: BTreeMap::new(),
            assembled: None,
        })
    }

    fn ingest_chunk(
        &mut self,
        chunk_index: u32,
        total_chunks: u32,
        hints_sha256: &str,
        hints: Vec<(u64, u64, u64)>,
    ) -> Result<(u32, bool), String> {
        if total_chunks != self.total_chunks || hints_sha256 != self.expected_sha256 {
            return Err("hints chunk header mismatches established shard metadata".into());
        }
        if chunk_index >= self.total_chunks {
            return Err(format!(
                "hints chunk_index {chunk_index} out of range 0..{}",
                self.total_chunks
            ));
        }
        if let Some(existing) = self.received.get(&chunk_index) {
            if existing == &hints {
                return Ok((self.received.len() as u32, self.assembled.is_some()));
            }
            return Err(format!("conflicting duplicate hints chunk {chunk_index}"));
        }
        self.received.insert(chunk_index, hints);
        if self.received.len() as u32 == self.total_chunks {
            let mut merged = Vec::new();
            for idx in 0..self.total_chunks {
                let Some(part) = self.received.get(&idx) else {
                    return Err(format!("missing hints chunk {idx}"));
                };
                merged.extend_from_slice(part);
            }
            let actual_sha = hints_digest_sha256(&merged);
            if actual_sha != self.expected_sha256 {
                return Err(format!(
                    "assembled hints SHA-256 mismatch (expected {}, got {actual_sha})",
                    self.expected_sha256
                ));
            }
            self.assembled = Some(merged);
            return Ok((self.total_chunks, true));
        }
        Ok((self.received.len() as u32, false))
    }
}

#[derive(Clone, Debug)]
enum NodeFinalizeSlot {
    NotStarted,
    Pending,
    Complete(NodeFinalizedSummaryV2),
    Failed(String),
}

#[derive(Clone)]
struct CapturedPayloadSpec {
    cut_point: BackupCutPointK,
    cut_point_sha256: String,
    metadata_snapshot: crate::runtime::metadata::MetadataFreezeSnapshot,
    tablets: Vec<BackupTabletReceiptV2>,
    expected_files: BTreeMap<String, u64>,
}

struct NodeBackupV2Session {
    owner: BackupFreezeOwner,
    coordinator_node_id: u64,
    generation: u64,
    snap_dir: PathBuf,
    snap_dir_inode: u64,
    ca_sha256: String,
    leaf_spki_sha256: String,
    hints: Option<ShardedHintsAssembler>,
    captured: Option<CapturedPayloadSpec>,
    checked: bool,
    finalize_slot: Arc<Mutex<NodeFinalizeSlot>>,
}

#[derive(Clone)]
struct CoordinatorPendingNode {
    node_id: u64,
    nonce: String,
    generation: u64,
    cut_point_sha256: String,
    has_cluster_meta: bool,
    cluster_meta_sha256: Option<String>,
    finalized: Option<NodeFinalizedSummaryV2>,
}

struct CoordinatorV2Job {
    cut_id: String,
    attempt: String,
    cluster: String,
    cluster_identity_sha256: String,
    source_ca_sha256: String,
    source_leaf_spki_sha256_by_node: BTreeMap<u64, String>,
    rf: u8,
    cut_point: BackupCutPointK,
    cut_point_sha256: String,
    expected_tablets_sha256: String,
    leader_node_id: u64,
    leader_term: u64,
    t_observed_ms: u64,
    unfrozen_at_ms: u64,
    freeze_ms: u64,
    nodes: BTreeMap<u64, CoordinatorPendingNode>,
    outcome: CoordinatorJobOutcome,
    observation: metrics::CoordinatorAttempt,
}

enum CoordinatorJobOutcome {
    Pending,
    Complete(Box<CutReceiptV2>),
    Failed(String),
}

#[derive(Default)]
pub(crate) struct BackupV2RuntimeState {
    /// Per-node sessions keyed by `(cut_id, attempt)`.
    node_sessions: BTreeMap<(String, String), NodeBackupV2Session>,
    /// Coordinator async Finalize jobs keyed by `attempt`.
    coordinator_jobs: BTreeMap<String, CoordinatorV2Job>,
    metrics: metrics::BackupMetrics,
}

impl BackupV2RuntimeState {
    fn prune_old_sessions(&mut self) {
        while self.node_sessions.len() > MAX_RETAINED_SESSIONS {
            if let Some(first_key) = self.node_sessions.keys().next().cloned() {
                self.node_sessions.remove(&first_key);
            } else {
                break;
            }
        }
        while self.coordinator_jobs.len() > MAX_RETAINED_SESSIONS {
            if let Some(first_key) = self.coordinator_jobs.keys().next().cloned() {
                self.coordinator_jobs.remove(&first_key);
            } else {
                break;
            }
        }
    }
}

// ===========================================================================
// Helpers: Validation, Random IDs, Safe FS Operations, Sharded Hints, Hashing
// ===========================================================================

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

pub(crate) fn validate_hex_token(name: &str, token: &str) -> Result<(), String> {
    if token.len() < 16
        || token.len() > 64
        || !token
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(format!("{name} must be 16..=64 lowercase hex characters"));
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
    let ms = now_unix_ms();
    format!("cut-{ms}-{}", &random_hex_128()[..16])
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

pub(crate) fn hints_digest_sha256(hints: &[(u64, u64, u64)]) -> String {
    canonical_domain_sha256("secondary-hints", &hints)
}

/// Compute the digest once, then materialize and size-check only the next RPC 37 frame.
pub(crate) fn build_sharded_hints_chunks<'a>(
    cut_id: &'a str,
    attempt: &'a str,
    nonce: &'a str,
    generation: u64,
    hints: &'a [(u64, u64, u64)],
) -> (
    String,
    impl ExactSizeIterator<Item = Result<BackupRpcRequest, String>> + 'a,
) {
    let digest = hints_digest_sha256(hints);
    let hints_sha256 = digest.clone();
    let chunks = hints.chunks(MAX_HINTS_PER_CHUNK);
    let total_chunks = chunks.len() as u32;
    let requests = chunks.enumerate().map(move |(idx, chunk)| {
        let req = BackupRpcRequest::HintsChunkV2 {
            cut_id: cut_id.to_owned(),
            attempt: attempt.to_owned(),
            nonce: nonce.to_owned(),
            generation,
            chunk_index: idx as u32,
            total_chunks,
            hints_sha256: hints_sha256.clone(),
            hints: chunk.to_vec(),
        };
        let encoded_len = serde_json::to_vec(&req)
            .map_err(|e| format!("serialize hints chunk {idx}: {e}"))?
            .len();
        if encoded_len >= peer_rpc::BACKUP_SNAPSHOT_MAX_REQUEST_BYTES {
            return Err(format!(
                "hints chunk {idx} encoded length {encoded_len} exceeds RPC 37 limit {}",
                peer_rpc::BACKUP_SNAPSHOT_MAX_REQUEST_BYTES
            ));
        }
        Ok(req)
    });
    (digest, requests)
}

fn dir_inode(meta: &std::fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        meta.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        0
    }
}

fn ensure_private_dir_no_symlink(path: &Path) -> Result<std::fs::Metadata, String> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!(
                    "backup directory path {} is not a real directory",
                    path.display()
                ));
            }
            Ok(meta)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(path)
                    .map_err(|e| format!("create backup dir {}: {e}", path.display()))?;
            }
            #[cfg(not(unix))]
            {
                std::fs::create_dir(path)
                    .map_err(|e| format!("create backup dir {}: {e}", path.display()))?;
            }
            std::fs::symlink_metadata(path)
                .map_err(|e| format!("stat created backup dir {}: {e}", path.display()))
        }
        Err(err) => Err(format!("stat backup dir {}: {err}", path.display())),
    }
}

fn create_private_dir_strict(path: &Path) -> Result<std::fs::Metadata, String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|e| format!("create backup cut dir {}: {e}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir(path)
            .map_err(|e| format!("create backup cut dir {}: {e}", path.display()))?;
    }
    let meta = std::fs::symlink_metadata(path)
        .map_err(|e| format!("stat backup cut dir {}: {e}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(format!(
            "created backup cut dir {} is not a real directory",
            path.display()
        ));
    }
    Ok(meta)
}

fn write_private_file_new(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(path)
        .map_err(|e| format!("create {}: {e}", path.display()))?;
    f.write_all(bytes)
        .map_err(|e| format!("write {}: {e}", path.display()))?;
    f.sync_all()
        .map_err(|e| format!("fsync {}: {e}", path.display()))?;
    Ok(())
}

fn copy_private_file(src: &Path, dst: &Path, diag: &mut CaptureDiagnostic) -> Result<u64, String> {
    diag.enter("copy_file");
    let meta = std::fs::symlink_metadata(src)
        .map_err(|e| format!("stat backup source {}: {e}", src.display()))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(format!(
            "backup source {} must be a regular non-symlink file",
            src.display()
        ));
    }
    let reader = std::fs::File::open(src)
        .map_err(|e| format!("open backup source {}: {e}", src.display()))?;
    write_private_payload_file(reader, dst, diag)
}

fn write_private_payload_file(
    mut reader: impl std::io::Read,
    dst: &Path,
    diag: &mut CaptureDiagnostic,
) -> Result<u64, String> {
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
    *diag.copy_time.get_or_insert(Duration::ZERO) += diag.entered.elapsed();
    diag.enter("sync_file");
    writer
        .sync_all()
        .map_err(|e| format!("fsync backup file {}: {e}", dst.display()))?;
    *diag.file_sync_time.get_or_insert(Duration::ZERO) += diag.entered.elapsed();
    Ok(copied)
}

fn read_owner_file_strict(snap_dir: &Path) -> Result<BackupOwnerFile, String> {
    let owner_path = snap_dir.join(OWNER_FILE_NAME);
    let meta = std::fs::symlink_metadata(&owner_path)
        .map_err(|e| format!("stat {}: {e}", owner_path.display()))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(format!(
            "{} is not a regular non-symlink file",
            owner_path.display()
        ));
    }
    let raw =
        std::fs::read(&owner_path).map_err(|e| format!("read {}: {e}", owner_path.display()))?;
    let parsed: BackupOwnerFile =
        serde_json::from_slice(&raw).map_err(|e| format!("parse {}: {e}", owner_path.display()))?;
    if parsed.format != V2_OWNER_FORMAT {
        return Err(format!("unexpected owner file format: {}", parsed.format));
    }
    Ok(parsed)
}

/// Removes `<cluster_dir>/backups-v2/<cut_id>` ONLY after verifying:
/// 1. `cluster_dir`, `backups-v2`, and `<cut_id>` are real non-symlink directories,
/// 2. optional recorded `expected_inode` matches `snap_dir`,
/// 3. `owner.json` is a regular non-symlink file matching `(cut_id, attempt, node_id, nonce)`,
/// 4. when `forbid_complete` is true (AbortV2), `complete.json` is absent.
///
/// Moves `<cut_id>` atomically into `backups-v2/.trash/<unique>` before recursive removal.
pub(crate) fn remove_owned_v2_dir(
    cluster_dir: &Path,
    cut_id: &str,
    attempt: &str,
    node_id: u64,
    nonce: &str,
    expected_inode: Option<u64>,
    forbid_complete: bool,
) -> Result<bool, String> {
    validate_cut_id(cut_id)?;
    validate_hex_token("attempt", attempt)?;
    validate_hex_token("nonce", nonce)?;

    let root_meta = std::fs::symlink_metadata(cluster_dir)
        .map_err(|e| format!("stat cluster dir {}: {e}", cluster_dir.display()))?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(format!(
            "cluster dir {} is not a real directory",
            cluster_dir.display()
        ));
    }
    let v2_root = cluster_dir.join(BACKUPS_V2_DIR_NAME);
    match std::fs::symlink_metadata(&v2_root) {
        Ok(m) if !m.file_type().is_symlink() && m.is_dir() => {}
        Ok(_) => {
            return Err(format!(
                "refusing cleanup: {} is not a real directory",
                v2_root.display()
            ));
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(format!("stat {}: {err}", v2_root.display())),
    }

    let snap_dir = v2_root.join(cut_id);
    let snap_meta = match std::fs::symlink_metadata(&snap_dir) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(format!("stat {}: {err}", snap_dir.display())),
    };
    if snap_meta.file_type().is_symlink() || !snap_meta.is_dir() {
        return Err(format!(
            "refusing cleanup: {} is not a real directory",
            snap_dir.display()
        ));
    }
    if let Some(exp_ino) = expected_inode {
        let actual_ino = dir_inode(&snap_meta);
        if exp_ino != 0 && actual_ino != exp_ino {
            return Err(format!(
                "refusing cleanup of {}: directory inode changed ({exp_ino} != {actual_ino})",
                snap_dir.display()
            ));
        }
    }
    let owner = read_owner_file_strict(&snap_dir)?;
    if owner.cut_id != cut_id
        || owner.attempt != attempt
        || owner.node_id != node_id
        || owner.nonce != nonce
    {
        return Err(format!(
            "refusing cleanup of {}: owner mismatch",
            snap_dir.display()
        ));
    }
    if forbid_complete {
        match std::fs::symlink_metadata(snap_dir.join(COMPLETE_FILE_NAME)) {
            Ok(_) => {
                return Err(format!(
                    "refusing abort of published snapshot {}: complete.json already exists; use explicit CleanupV2",
                    snap_dir.display()
                ));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(format!("stat complete.json: {err}")),
        }
    }

    let trash_root = v2_root.join(TRASH_DIR_NAME);
    let _ = ensure_private_dir_no_symlink(&trash_root)?;
    let trash_dest = trash_root.join(format!("{cut_id}-{attempt}-{}", random_hex_128()));
    std::fs::rename(&snap_dir, &trash_dest).map_err(|e| {
        format!(
            "atomic move {} -> {}: {e}",
            snap_dir.display(),
            trash_dest.display()
        )
    })?;
    let _ = RealFs::default().sync_dir(&v2_root);
    std::fs::remove_dir_all(&trash_dest)
        .map_err(|e| format!("remove trashed backup {}: {e}", trash_dest.display()))?;
    let _ = RealFs::default().sync_dir(&trash_root);
    Ok(true)
}

fn stream_file_sha256(path: &Path) -> Result<(u64, String), String> {
    use sha2::{Digest, Sha256};
    let meta =
        std::fs::symlink_metadata(path).map_err(|e| format!("stat {}: {e}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(format!(
            "refusing to hash non-regular/symlink path {}",
            path.display()
        ));
    }
    let mut file =
        std::fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; STREAM_HASH_BUF_BYTES];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("read {}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok((total, hex))
}

fn collect_actual_payload_files(
    payload_root: &Path,
    rel_prefix: &str,
    out: &mut BTreeMap<String, u64>,
) -> Result<(), String> {
    let dir = if rel_prefix.is_empty() {
        payload_root.to_path_buf()
    } else {
        payload_root.join(rel_prefix)
    };
    let mut names = Vec::new();
    for entry in std::fs::read_dir(&dir).map_err(|e| format!("read_dir {}: {e}", dir.display()))? {
        let entry = entry.map_err(|e| format!("read_dir entry {}: {e}", dir.display()))?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| format!("non-UTF-8 filename under {}", dir.display()))?;
        names.push(name);
    }
    names.sort();
    for name in names {
        let rel = if rel_prefix.is_empty() {
            name.clone()
        } else {
            format!("{rel_prefix}/{name}")
        };
        let path = payload_root.join(&rel);
        let meta = std::fs::symlink_metadata(&path)
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        if meta.file_type().is_symlink() {
            return Err(format!("symlink not permitted in payload: {rel}"));
        }
        if meta.is_dir() {
            collect_actual_payload_files(payload_root, &rel, out)?;
        } else if meta.file_type().is_file() {
            out.insert(rel, meta.len());
        } else {
            return Err(format!("special file not permitted in payload: {rel}"));
        }
    }
    Ok(())
}

/// Runs source-side streaming SHA-256 verification of every captured payload file and atomically
/// publishes `<snap_dir>/complete.json` (outside `payload/`, never self-hashed).
#[allow(clippy::too_many_arguments)]
fn finalize_node_snapshot_v2(
    snap_dir: &Path,
    cut_id: &str,
    attempt: &str,
    node_id: u64,
    owner_nonce: &str,
    generation: u64,
    ca_sha256: &str,
    leaf_spki_sha256: &str,
    captured: &CapturedPayloadSpec,
) -> Result<NodeFinalizedSummaryV2, String> {
    let payload_root = snap_dir.join(PAYLOAD_DIR_NAME);
    let mut actual_files = BTreeMap::new();
    collect_actual_payload_files(&payload_root, "", &mut actual_files)?;
    if actual_files != captured.expected_files {
        return Err(format!(
            "payload file set mismatch during finalize (expected {} files, found {} files)",
            captured.expected_files.len(),
            actual_files.len()
        ));
    }

    let mut entries = Vec::with_capacity(actual_files.len());
    let mut total_bytes = 0u64;
    for (rel, expected_len) in &actual_files {
        let (hashed_len, sha256) = stream_file_sha256(&payload_root.join(rel))?;
        if hashed_len != *expected_len {
            return Err(format!(
                "payload file {rel} size changed while hashing ({expected_len} -> {hashed_len})"
            ));
        }
        total_bytes = total_bytes.saturating_add(hashed_len);
        entries.push(BackupCompleteFileEntry {
            path: rel.clone(),
            bytes: hashed_len,
            sha256,
        });
    }

    let tablet_table_sha256 = canonical_domain_sha256("node-tablet-table", &captured.tablets);
    let manifest = NodeCompleteManifestV2 {
        format: V2_NODE_COMPLETE_FORMAT.to_owned(),
        cut_id: cut_id.to_owned(),
        attempt: attempt.to_owned(),
        node_id,
        owner_nonce: owner_nonce.to_owned(),
        generation,
        cut_point: captured.cut_point.clone(),
        cut_point_sha256: captured.cut_point_sha256.clone(),
        ca_sha256: ca_sha256.to_owned(),
        leaf_spki_sha256: leaf_spki_sha256.to_owned(),
        metadata_snapshot: captured.metadata_snapshot.clone(),
        tablets: captured.tablets.clone(),
        tablet_table_sha256: tablet_table_sha256.clone(),
        total_files: entries.len(),
        total_bytes,
        files: entries,
    };
    let manifest_bytes =
        serde_json::to_vec(&manifest).map_err(|e| format!("serialize complete.json: {e}"))?;
    let complete_sha256 = crate::peer_tls::sha256_hex(&manifest_bytes);

    let tmp_path = snap_dir.join(COMPLETE_TMP_FILE_NAME);
    let final_path = snap_dir.join(COMPLETE_FILE_NAME);
    let _ = std::fs::remove_file(&tmp_path);
    write_private_file_new(&tmp_path, &manifest_bytes)?;
    std::fs::rename(&tmp_path, &final_path).map_err(|e| {
        format!(
            "atomic publish {} -> {}: {e}",
            tmp_path.display(),
            final_path.display()
        )
    })?;
    RealFs::default()
        .sync_dir(snap_dir)
        .map_err(|e| format!("sync {}: {e}", snap_dir.display()))?;

    let abs_dir = std::fs::canonicalize(snap_dir).unwrap_or_else(|_| snap_dir.to_path_buf());
    Ok(NodeFinalizedSummaryV2 {
        node_id,
        snapshot_dir: abs_dir.display().to_string(),
        complete_sha256,
        files: manifest.total_files,
        bytes: manifest.total_bytes,
        tablet_table_sha256,
    })
}

// Rechecking a freeze can retire its owner. Keep the last successful write
// receipt and only the metadata result from the named check. Completed work
// is timed separately from the failing stage, after which all guards drop.
struct CaptureDiagnostic {
    stage: &'static str,
    entered: Instant,
    freeze_check: Option<&'static str>,
    last_verified_remaining_ms: Option<u64>,
    metadata_frozen: Option<bool>,
    pool_wait_ms: Option<u64>,
    snapshot_ms: Option<u64>,
    copy_time: Option<Duration>,
    file_sync_time: Option<Duration>,
    payload_sync_ms: Option<u64>,
    snapshot_sync_ms: Option<u64>,
}

impl CaptureDiagnostic {
    fn run(
        local_node: u64,
        capture: impl FnOnce(&mut Self) -> Result<BackupRpcReply, String>,
    ) -> Result<BackupRpcReply, String> {
        let started = Instant::now();
        let mut diag = Self {
            stage: "validate",
            entered: started,
            freeze_check: None,
            last_verified_remaining_ms: None,
            metadata_frozen: None,
            pool_wait_ms: None,
            snapshot_ms: None,
            copy_time: None,
            file_sync_time: None,
            payload_sync_ms: None,
            snapshot_sync_ms: None,
        };
        capture(&mut diag).inspect_err(|_| {
            let end = Instant::now();
            tracing::warn!(
                local_node,
                stage = diag.stage,
                stage_ms = end.duration_since(diag.entered).as_millis() as u64,
                capture_ms = end.duration_since(started).as_millis() as u64,
                freeze_check = diag.freeze_check,
                last_verified_remaining_ms = diag.last_verified_remaining_ms,
                metadata_frozen_at_check = diag.metadata_frozen,
                pool_wait_ms = diag.pool_wait_ms,
                snapshot_ms = diag.snapshot_ms,
                copy_ms = diag.copy_time.map(|d| d.as_millis() as u64),
                file_sync_ms = diag.file_sync_time.map(|d| d.as_millis() as u64),
                payload_sync_ms = diag.payload_sync_ms,
                snapshot_sync_ms = diag.snapshot_sync_ms,
                "V2 backup capture failed"
            );
        })
    }

    fn enter(&mut self, stage: &'static str) {
        self.stage = stage;
        self.entered = Instant::now();
    }

    fn elapsed_ms(&self) -> u64 {
        self.entered.elapsed().as_millis() as u64
    }
}

// Keep the diagnostic separate from the caller's error. Only the coordinator
// selects a failure, in the same join order as the returned error.
#[derive(Clone, Copy)]
struct CutFailure {
    kind: &'static str,
    target: Option<u64>,
}

impl CutFailure {
    fn node(kind: &'static str, target: u64) -> Self {
        Self {
            kind,
            target: (target != 0).then_some(target),
        }
    }

    fn expired(call: Option<&peer_rpc::AdminCall>) -> Self {
        let kind = if call.is_some_and(|c| Instant::now() >= c.deadline) {
            "outer_deadline"
        } else {
            "outer_cancelled"
        };
        Self { kind, target: None }
    }
}

// The release guard and explicit abort paths share these observations on the
// coordinator thread. Stop the failed stage's clock before either cleanup RPC.
#[derive(Default)]
struct CutCleanup {
    started: Cell<Option<Instant>>,
    release_failed: Cell<Option<u64>>,
    abort_failed: Cell<Option<u64>>,
}

struct CutDiagnostic {
    stage: &'static str,
    started: Instant,
    registration: &'static str,
    failure: CutFailure,
}

impl CutDiagnostic {
    fn start(stage: &'static str) -> Self {
        Self {
            stage,
            started: Instant::now(),
            registration: "before",
            failure: CutFailure {
                kind: "rejected",
                target: None,
            },
        }
    }

    fn enter(&mut self, stage: &'static str) {
        self.stage = stage;
        self.started = Instant::now();
    }

    fn warn(
        &self,
        local: u64,
        status_code: u16,
        call: Option<&peer_rpc::AdminCall>,
        cleanup: &CutCleanup,
    ) {
        let now = Instant::now();
        let end = cleanup.started.get().unwrap_or(now);
        // An inner error can win even though the outer stream expires during cleanup.
        let deadline_elapsed = call.filter(|c| now >= c.deadline).map(|c| {
            if c.deadline > end {
                "during_cleanup"
            } else {
                "by_stage_end"
            }
        });
        tracing::warn!(
            local_node = (local != 0).then_some(local),
            status_code,
            stage = self.stage,
            stage_ms = end.duration_since(self.started).as_millis() as u64,
            registration = self.registration,
            failure = self.failure.kind,
            target_node = self.failure.target,
            outer_deadline_elapsed = deadline_elapsed,
            cleanup_ms = cleanup
                .started
                .get()
                .map(|t| now.duration_since(t).as_millis() as u64),
            cleanup_release_failed_node = cleanup.release_failed.get(),
            cleanup_abort_failed_node = cleanup.abort_failed.get(),
            "V2 backup cut failed"
        );
    }
}

// ===========================================================================
// RAII Release Guard (Releases data/metadata/maintenance FIRST, then barrier)
// ===========================================================================

struct ReleaseGuardV2<'a> {
    runtime: &'a ClusterRuntime,
    control: &'a BackupControlCallbacks,
    cut_id: &'a str,
    attempt: &'a str,
    reserved: &'a BTreeMap<u64, (u64, String)>,
    nonces: &'a BTreeMap<u64, String>,
    cleanup: &'a CutCleanup,
    release_sent: bool,
}

impl ReleaseGuardV2<'_> {
    fn release_nodes(&self) -> Result<(), (CutFailure, String)> {
        let runtime = self.runtime;
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(self.reserved.len());
            for (&nid, &(generation, _)) in self.reserved {
                let req = BackupRpcRequest::ReleaseV2 {
                    cut_id: self.cut_id.to_owned(),
                    attempt: self.attempt.to_owned(),
                    nonce: self.nonces[&nid].clone(),
                    generation: Some(generation),
                };
                handles.push((nid, scope.spawn(move || runtime.call_cut_rpc(nid, &req))));
            }
            // Join every release, even if an earlier node refused or lost its reply.
            let mut result = Ok(());
            for (nid, handle) in handles {
                let (failure, reason) = match handle.join() {
                    Ok(Ok(BackupRpcReply::ReleasedV2 { released: true })) => continue,
                    Ok(Ok(BackupRpcReply::ReleasedV2 { released: false })) => (
                        CutFailure::node("not_released", nid),
                        "no matching freeze released".to_owned(),
                    ),
                    Ok(Ok(_)) => (
                        CutFailure::node("unexpected_reply", nid),
                        "unexpected reply".to_owned(),
                    ),
                    Ok(Err(err)) => err,
                    Err(_) => (
                        CutFailure::node("worker_panic", nid),
                        "worker panicked".to_owned(),
                    ),
                };
                if result.is_ok() {
                    result = Err((failure, format!("ReleaseV2 failed on node-{nid}: {reason}")));
                }
            }
            result
        })
    }

    fn abort(&self) {
        self.runtime.abort_reserved_nodes_v2(
            self.cut_id,
            self.attempt,
            self.reserved,
            self.nonces,
            self.cleanup,
        );
    }

    // Only the post-Check success path can hand the captured payloads to Finalize.
    fn finish(mut self) -> Result<(), (CutFailure, String)> {
        self.release_sent = true;
        let result = self.release_nodes();
        if result.is_err() {
            self.abort();
        }
        result
    }
}

impl Drop for ReleaseGuardV2<'_> {
    fn drop(&mut self) {
        // Earlier failures keep their original error and still release/abort all reservations.
        if !self.release_sent {
            self.cleanup.started.set(Some(Instant::now()));
            if let Err((failure, _)) = self.release_nodes() {
                self.cleanup.release_failed.set(failure.target);
            }
            self.abort();
        }
        (self.control.release_barrier)(self.attempt);
    }
}

// ===========================================================================
// ClusterRuntime RPC 37 V2 Execution & Coordination
// ===========================================================================

impl ClusterRuntime {
    fn canonical_genesis_peers(&self) -> Result<BTreeMap<u64, String>, String> {
        let product = self.product().map_err(|e| e.message)?;
        Ok(product
            .rpc
            .peers
            .iter()
            .map(|(&id, addr)| (id, addr.to_string()))
            .collect())
    }

    pub(crate) fn handle_backup_snapshot_rpc(
        &self,
        peer: u64,
        body: &peer_rpc::PeerBody,
    ) -> Result<Vec<u8>, String> {
        let req: BackupRpcRequest = crate::control_plane::socket::parse(body)?;
        let reply = self.execute_local_backup_rpc(peer, req, body.admin.as_deref());
        peer_rpc::reply(reply).map_err(|e| e.to_string())
    }

    fn execute_local_backup_rpc(
        &self,
        peer: u64,
        req: BackupRpcRequest,
        call: Option<&peer_rpc::AdminCall>,
    ) -> Result<BackupRpcReply, String> {
        let Some(product) = &self.product else {
            return Err("online backup requires multi-process product mode".into());
        };
        let my_id = product.rpc.id;
        let Some(node) = self.nodes.get(&NodeId(my_id)) else {
            return Err("online backup RPC must target a storage node".into());
        };
        let (ca_sha256, leaf_spki_sha256) = product.rpc.tls_fingerprints();

        match req {
            // Explicitly reject legacy V1 destructive phases (no silent downgrade; never touch backups-v2).
            BackupRpcRequest::Prepare
            | BackupRpcRequest::FreezePrimary { .. }
            | BackupRpcRequest::CaptureSnapshot { .. }
            | BackupRpcRequest::UnfreezePrimary { .. }
            | BackupRpcRequest::CleanupSnapshot { .. } => Err(
                "legacy backup V1 RPC 37 phase is disabled on V2 nodes; upgrade client/coordinator to backup V2"
                    .into(),
            ),

            BackupRpcRequest::ProbeCapabilitiesV2 => Ok(BackupRpcReply::CapabilitiesV2 {
                protocol_version: BACKUP_PROTOCOL_V2,
                node_id: my_id,
                ca_sha256: ca_sha256.to_owned(),
                leaf_spki_sha256: leaf_spki_sha256.to_owned(),
                max_hints_frame_bytes: peer_rpc::BACKUP_SNAPSHOT_MAX_REQUEST_BYTES,
            }),

            BackupRpcRequest::ReserveV2 {
                cut_id,
                attempt,
                nonce,
                coordinator_node_id,
                lease_ms,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                if peer != 0 && peer != coordinator_node_id {
                    return Err(format!(
                        "ReserveV2 mTLS peer {peer} does not match coordinator_node_id {coordinator_node_id}"
                    ));
                }
                let cluster_dir = &self.config.cluster_dir;
                if cluster_dir.join("tablet-genesis-pending").exists() {
                    return Err(
                        "bootstrap or genesis marker present; refusing online backup".into(),
                    );
                }
                let clamped_ms = lease_ms.clamp(MIN_FREEZE_LEASE_MS, MAX_FREEZE_LEASE_MS);
                let owner = BackupFreezeOwner {
                    cut_id: cut_id.clone(),
                    attempt: attempt.clone(),
                    nonce: nonce.clone(),
                };

                // Exclusive directory reservation + owner.json fsync under backup_op_lock.
                let (snap_dir, snap_inode) = {
                    let _op = product.backup_op_lock.lock();
                    let v1_collision = cluster_dir.join(BACKUPS_V1_DIR_NAME).join(&cut_id);
                    if std::fs::symlink_metadata(&v1_collision).is_ok() {
                        return Err(format!(
                            "cut_id '{cut_id}' collides with existing legacy backups/{cut_id} directory"
                        ));
                    }
                    let v2_root = cluster_dir.join(BACKUPS_V2_DIR_NAME);
                    let _ = ensure_private_dir_no_symlink(&v2_root)?;
                    let snap_dir = v2_root.join(&cut_id);
                    let inode = match std::fs::symlink_metadata(&snap_dir) {
                        Ok(existing_meta) => {
                            if existing_meta.file_type().is_symlink() || !existing_meta.is_dir() {
                                return Err(format!(
                                    "backups-v2/{cut_id} exists and is not a regular directory"
                                ));
                            }
                            // Allow idempotent ReserveV2 replay ONLY for the exact same owner.
                            let existing_owner = read_owner_file_strict(&snap_dir)?;
                            if existing_owner.cut_id != cut_id
                                || existing_owner.attempt != attempt
                                || existing_owner.node_id != my_id
                                || existing_owner.nonce != nonce
                            {
                                return Err(format!(
                                    "backup cut '{cut_id}' already exists on node-{my_id} with a different owner"
                                ));
                            }
                            dir_inode(&existing_meta)
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                            let meta = create_private_dir_strict(&snap_dir)?;
                            let owner_file = BackupOwnerFile {
                                format: V2_OWNER_FORMAT.to_owned(),
                                cut_id: cut_id.clone(),
                                attempt: attempt.clone(),
                                node_id: my_id,
                                nonce: nonce.clone(),
                                coordinator_node_id,
                                created_at_ms: now_unix_ms(),
                            };
                            let owner_bytes = serde_json::to_vec(&owner_file)
                                .map_err(|e| format!("serialize owner.json: {e}"))?;
                            if let Err(err) =
                                write_private_file_new(&snap_dir.join(OWNER_FILE_NAME), &owner_bytes)
                            {
                                let _ = std::fs::remove_dir_all(&snap_dir);
                                return Err(err);
                            }
                            if let Err(err) =
                                create_private_dir_strict(&snap_dir.join(PAYLOAD_DIR_NAME))
                            {
                                let _ = std::fs::remove_dir_all(&snap_dir);
                                return Err(err);
                            }
                            RealFs::default()
                                .sync_dir(&snap_dir)
                                .map_err(|e| format!("sync {}: {e}", snap_dir.display()))?;
                            RealFs::default()
                                .sync_dir(&v2_root)
                                .map_err(|e| format!("sync {}: {e}", v2_root.display()))?;
                            dir_inode(&meta)
                        }
                        Err(err) => {
                            return Err(format!("stat {}: {err}", snap_dir.display()));
                        }
                    };
                    (snap_dir, inode)
                };

                // Reserve monotonic non-reopenable write-freeze generation.
                let reserved_at = Instant::now();
                let receipt = match product
                    .writes
                    .reserve_backup(&owner, Duration::from_millis(clamped_ms))
                {
                    Ok(r) => r,
                    Err(err) => {
                        let _op = product.backup_op_lock.lock();
                        let _ = remove_owned_v2_dir(
                            cluster_dir,
                            &cut_id,
                            &attempt,
                            my_id,
                            &nonce,
                            Some(snap_inode),
                            true,
                        );
                        return Err(err.message);
                    }
                };

                // Warm-up L0 checkpoint before freezing writes.
                if let Err(err) = (|| -> Result<(), String> {
                    let mut pool = self.exclusive_pool(node)?;
                    pool.checkpoint_for_backup_prepare()
                        .map_err(|e| format!("prepare backup checkpoint on node-{my_id}: {e}"))
                })() {
                    if product.writes.release_backup(&owner, Some(receipt.generation)) {
                        metrics::record_release(product, &owner, Instant::now());
                    }
                    let _op = product.backup_op_lock.lock();
                    let _ = remove_owned_v2_dir(
                        cluster_dir,
                        &cut_id,
                        &attempt,
                        my_id,
                        &nonce,
                        Some(snap_inode),
                        true,
                    );
                    return Err(err);
                }

                let abs_dir =
                    std::fs::canonicalize(&snap_dir).unwrap_or_else(|_| snap_dir.clone());
                {
                    let mut v2 = product.backup_v2.lock();
                    v2.prune_old_sessions();
                    v2.metrics.reserved(&owner, &receipt, reserved_at);
                    v2.node_sessions.insert(
                        (cut_id, attempt),
                        NodeBackupV2Session {
                            owner,
                            coordinator_node_id,
                            generation: receipt.generation,
                            snap_dir,
                            snap_dir_inode: snap_inode,
                            ca_sha256: ca_sha256.to_owned(),
                            leaf_spki_sha256: leaf_spki_sha256.to_owned(),
                            hints: None,
                            captured: None,
                            checked: false,
                            finalize_slot: Arc::new(Mutex::new(NodeFinalizeSlot::NotStarted)),
                        },
                    );
                }
                Ok(BackupRpcReply::ReservedV2 {
                    node_id: my_id,
                    generation: receipt.generation,
                    remaining_ms: receipt.remaining_ms,
                    snapshot_dir: abs_dir.display().to_string(),
                    ca_sha256: ca_sha256.to_owned(),
                    leaf_spki_sha256: leaf_spki_sha256.to_owned(),
                })
            }

            BackupRpcRequest::BarrierV2 {
                cut_id,
                attempt,
                lease_ms,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                let ctrl = product
                    .backup_control
                    .as_ref()
                    .ok_or_else(|| "backup control callbacks unavailable".to_owned())?;
                let clamped_ms = lease_ms.clamp(MIN_FREEZE_LEASE_MS, MAX_FREEZE_LEASE_MS);
                let (leader_term, barrier_l) = (ctrl.begin_barrier)(
                    &attempt,
                    Duration::from_millis(clamped_ms),
                )
                .map_err(|e| e.to_string())?;
                let genesis_peers = self.canonical_genesis_peers()?;
                let inspect = (ctrl.local_inspection)(
                    &product.cluster_name,
                    self.config.tablet_count,
                    &genesis_peers,
                )?;
                Ok(BackupRpcReply::BarrierAcquiredV2 {
                    leader_node_id: my_id,
                    leader_term,
                    barrier_log_id: BackupCutLogId::from(barrier_l),
                    cut_point: inspect.cut_point.clone(),
                    cut_point_sha256: inspect.cut_point_sha256,
                    expected_tablets_sha256: inspect.expected_tablets_sha256,
                    rf: inspect.rf,
                    active_node_ids: inspect.cut_point.active_node_ids,
                })
            }

            BackupRpcRequest::FreezeV2 {
                cut_id,
                attempt,
                nonce,
                generation,
                expected_barrier_log_id,
                expected_cut_point_sha256,
                lease_ms,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                let ctrl = product
                    .backup_control
                    .as_ref()
                    .ok_or_else(|| "backup control callbacks unavailable".to_owned())?;
                let observation =
                    self.verify_v2_session_peer(&cut_id, &attempt, &nonce, generation, peer)?;

                let clamped_ms = lease_ms.clamp(MIN_FREEZE_LEASE_MS, MAX_FREEZE_LEASE_MS);
                let deadline = Instant::now() + Duration::from_millis(clamped_ms);

                // 1) Wait for local Raft to apply and settle at barrier L, verify K0 matches.
                (ctrl.wait_applied_log)(expected_barrier_log_id.into_cp_log_id(), deadline)?;
                let genesis_peers = self.canonical_genesis_peers()?;
                let inspection = (ctrl.local_inspection)(
                    &product.cluster_name,
                    self.config.tablet_count,
                    &genesis_peers,
                )?;
                if inspection.cut_point_sha256 != expected_cut_point_sha256 {
                    return Err(format!(
                        "node-{my_id} cut point K0 mismatch (expected {expected_cut_point_sha256}, got {})",
                        inspection.cut_point_sha256
                    ));
                }

                // 2) Pause maintenance/retention publication and drain in-flight maintenance step.
                product.maintenance_gate.pause_and_drain(&attempt, deadline)?;

                // 3) Freeze metadata admission, drain in-flight metadata writers, fix cluster_meta.json.
                let metadata_snapshot = match self.freeze_local_metadata(&attempt, deadline) {
                    Ok(snap) => snap,
                    Err(err) => {
                        product.maintenance_gate.resume(&attempt);
                        return Err(err);
                    }
                };

                // 4) Freeze primary writes (Reserved -> Frozen) and drain active_tablets.
                let owner = BackupFreezeOwner {
                    cut_id,
                    attempt: attempt.clone(),
                    nonce,
                };
                let freeze_receipt = match product.writes.freeze_backup(&owner, generation) {
                    Ok(r) => r,
                    Err(err) => {
                        self.unfreeze_local_metadata(&attempt);
                        product.maintenance_gate.resume(&attempt);
                        return Err(err.message);
                    }
                };

                observation.frozen(&freeze_receipt, Instant::now());
                let primary_commits = node.pool.read().primary_commit_watermarks();
                Ok(BackupRpcReply::FrozenV2 {
                    node_id: my_id,
                    generation: freeze_receipt.generation,
                    remaining_ms: freeze_receipt.remaining_ms,
                    cut_point_sha256: inspection.cut_point_sha256,
                    primary_commits,
                    metadata_snapshot,
                })
            }

            BackupRpcRequest::HintsChunkV2 {
                cut_id,
                attempt,
                nonce,
                generation,
                chunk_index,
                total_chunks,
                hints_sha256,
                hints,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                self.verify_v2_session_peer(&cut_id, &attempt, &nonce, generation, peer)?;
                let owner = BackupFreezeOwner {
                    cut_id: cut_id.clone(),
                    attempt: attempt.clone(),
                    nonce: nonce.clone(),
                };
                product
                    .writes
                    .verify_backup_freeze_active(&owner, generation)
                    .map_err(|e| e.message)?;

                let mut v2 = product.backup_v2.lock();
                let session = v2
                    .node_sessions
                    .get_mut(&(cut_id, attempt))
                    .ok_or_else(|| "missing V2 backup session for HintsChunkV2".to_owned())?;
                if session.hints.is_none() {
                    session.hints = Some(ShardedHintsAssembler::new(total_chunks, hints_sha256.clone())?);
                }
                let Some(asm) = session.hints.as_mut() else {
                    return Err("hints assembler missing".into());
                };
                let (received_chunks, complete) =
                    asm.ingest_chunk(chunk_index, total_chunks, &hints_sha256, hints)?;
                Ok(BackupRpcReply::HintsAckV2 {
                    received_chunks,
                    complete,
                })
            }

            BackupRpcRequest::CaptureV2 {
                cut_id,
                attempt,
                nonce,
                generation,
                expected_hints_sha256,
                expected_cut_point_sha256,
            } => CaptureDiagnostic::run(my_id, |diag| {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                diag.enter("session");
                self.verify_v2_session_peer(&cut_id, &attempt, &nonce, generation, peer)?;
                let ctrl = product
                    .backup_control
                    .as_ref()
                    .ok_or_else(|| "backup control callbacks unavailable".to_owned())?;
                let owner = BackupFreezeOwner {
                    cut_id: cut_id.clone(),
                    attempt: attempt.clone(),
                    nonce: nonce.clone(),
                };

                let verify_frozen = |diag: &mut CaptureDiagnostic, at: &'static str| {
                    diag.freeze_check = Some(at);
                    diag.metadata_frozen = None;
                    diag.enter("write_freeze");
                    let receipt = product
                        .writes
                        .verify_backup_freeze_active(&owner, generation)
                        .map_err(|e| e.message)?;
                    diag.last_verified_remaining_ms = Some(receipt.remaining_ms);
                    diag.enter("metadata_freeze");
                    let frozen = self.metadata_gate.is_frozen_by(&attempt);
                    diag.metadata_frozen = Some(frozen);
                    if !frozen {
                        return Err("metadata freeze not active during CaptureV2".to_owned());
                    }
                    Ok(())
                };
                verify_frozen(diag, "entry")?;

                // Extract verified assembled local secondary hints and session paths.
                diag.enter("load_session");
                let (snap_dir, local_hints_raw) = {
                    let v2 = product.backup_v2.lock();
                    let session = v2
                        .node_sessions
                        .get(&(cut_id.clone(), attempt.clone()))
                        .ok_or_else(|| "missing V2 backup session for CaptureV2".to_owned())?;
                    diag.enter("hints");
                    let hints = match &session.hints {
                        Some(asm) => {
                            let Some(merged) = &asm.assembled else {
                                return Err("incomplete sharded secondary hints at CaptureV2".into());
                            };
                            if asm.expected_sha256 != expected_hints_sha256 {
                                return Err("CaptureV2 expected_hints_sha256 mismatch".into());
                            }
                            merged.clone()
                        }
                        None => {
                            if hints_digest_sha256(&[]) != expected_hints_sha256 {
                                return Err(
                                    "missing sharded secondary hints for non-empty expected_hints_sha256"
                                        .into(),
                                );
                            }
                            Vec::new()
                        }
                    };
                    (session.snap_dir.clone(), hints)
                };

                let payload_dir = snap_dir.join(PAYLOAD_DIR_NAME);
                let store_rel_prefix = format!("node-{my_id}");
                let store_dest = payload_dir.join(&store_rel_prefix);
                let local_hints: Vec<(TabletId, Epoch, TabletSeq)> = local_hints_raw
                    .iter()
                    .map(|&(tid, ep, seq)| (TabletId(tid), Epoch(ep), TabletSeq(seq)))
                    .collect();

                diag.enter("pool_wait");
                let OnlineSnapshotSummary {
                    mut files,
                    mut bytes,
                    tablets,
                    published_files,
                } = {
                    let mut pool = self.exclusive_pool(node)?;
                    diag.pool_wait_ms = Some(diag.elapsed_ms());
                    // The lock wait can outlive either freeze.
                    verify_frozen(diag, "after_pool")?;
                    diag.enter("strict_snapshot");
                    pool.capture_online_snapshot_strict(&store_dest, &local_hints)
                        .map_err(|e| {
                            diag.stage = match &e {
                                ContractError::InvalidArgument(_) => "strict_snapshot_invalid",
                                ContractError::StorageIo(_) => "strict_snapshot_io",
                                _ => "strict_snapshot",
                            };
                            format!("capture strict V2 tablet snapshot on node-{my_id}: {e}")
                        })?
                };
                diag.snapshot_ms = Some(diag.elapsed_ms());

                let mut expected_files = BTreeMap::new();
                for PublishedSnapshotFile {
                    relative_path,
                    bytes: fbytes,
                    ..
                } in published_files
                {
                    expected_files.insert(format!("{store_rel_prefix}/{relative_path}"), fbytes);
                }

                // The synchronous checkpoint and snapshot can outlive the reservation.
                // Do not start copying cluster files for a cut that can no longer pass CheckV2.
                verify_frozen(diag, "after_snapshot")?;
                let cluster_dir = &self.config.cluster_dir;
                for name in ["tablet-enrolled", "tablet-identity.json"] {
                    let copied =
                        copy_private_file(&cluster_dir.join(name), &payload_dir.join(name), diag)?;
                    files = files.saturating_add(1);
                    bytes = bytes.saturating_add(copied);
                    expected_files.insert(name.to_owned(), copied);
                }

                // A local checkpoint may predate the barrier. Export the durable state once,
                // outside both the tablet pool and session locks, without extending the freeze.
                let raft_path = payload_dir.join("raft-state.json");
                let raft_bytes = {
                    verify_frozen(diag, "before_raft_export")?;
                    diag.enter("export_raft_image");
                    let image = (ctrl.durable_raft_image)()?;
                    verify_frozen(diag, "after_raft_export")?;
                    diag.enter("write_raft_image");
                    write_private_payload_file(image.as_slice(), &raft_path, diag)?
                };
                files = files.saturating_add(1);
                bytes = bytes.saturating_add(raft_bytes);
                expected_files.insert("raft-state.json".to_owned(), raft_bytes);

                for optional_name in ["tablet-joins.json", "cluster_meta.json"] {
                    let src = cluster_dir.join(optional_name);
                    if src.exists() {
                        let copied = copy_private_file(&src, &payload_dir.join(optional_name), diag)?;
                        files = files.saturating_add(1);
                        bytes = bytes.saturating_add(copied);
                        expected_files.insert(optional_name.to_owned(), copied);
                    }
                }
                diag.enter("sync_payload");
                RealFs::default()
                    .sync_dir(&payload_dir)
                    .map_err(|e| format!("sync {}: {e}", payload_dir.display()))?;
                diag.payload_sync_ms = Some(diag.elapsed_ms());
                diag.enter("sync_snapshot");
                RealFs::default()
                    .sync_dir(&snap_dir)
                    .map_err(|e| format!("sync {}: {e}", snap_dir.display()))?;
                diag.snapshot_sync_ms = Some(diag.elapsed_ms());

                // Re-inspect the REAL archived payload/raft-state.json (never a live status call).
                diag.enter("genesis_peers");
                let genesis_peers = self.canonical_genesis_peers()?;
                diag.enter("inspect_archive");
                let archived_raft = inspect_raft_state_file_for_backup(
                    &raft_path,
                    &product.cluster_name,
                    self.config.tablet_count,
                    &genesis_peers,
                )?;
                if archived_raft.cut_point_sha256 != expected_cut_point_sha256 {
                    diag.stage = "cut_point_mismatch";
                    return Err(format!(
                        "archived raft-state.json cut point K_file mismatch on node-{my_id} (expected {expected_cut_point_sha256}, got {})",
                        archived_raft.cut_point_sha256
                    ));
                }

                // Map each local tablet to its unique (scope_group, tablet_id) from archived catalog.
                let scope_by_tablet: BTreeMap<u64, u32> = archived_raft
                    .expected_tablets
                    .iter()
                    .map(|t| (t.tablet_id, t.scope_group))
                    .collect();
                let mut receipt_tablets = Vec::with_capacity(tablets.len());
                for t in tablets {
                    let scope_group = scope_by_tablet.get(&t.tablet_id).copied().unwrap_or(0);
                    receipt_tablets.push(BackupTabletReceiptV2 {
                        scope_group,
                        tablet_id: t.tablet_id,
                        epoch: t.epoch,
                        fenced_epoch: t.fenced_epoch,
                        role: t.role.to_owned(),
                        durable_seq: t.durable_seq,
                        committed_seq: t.committed_seq,
                        checkpoint_cut_seq: t.checkpoint_cut_seq,
                    });
                }

                // Capture exact cluster_meta.json digest of the copied file (if present).
                let metadata_snapshot = if let Some(&meta_len) = expected_files.get("cluster_meta.json")
                {
                    diag.enter("metadata_snapshot");
                    let (_, meta_sha) = stream_file_sha256(&payload_dir.join("cluster_meta.json"))?;
                    crate::runtime::metadata::MetadataFreezeSnapshot {
                        has_file: true,
                        sha256: Some(meta_sha),
                        bytes: meta_len,
                        scopes: self
                            .metadata_by_scope
                            .read()
                            .values()
                            .filter(|catalog| !catalog.families().is_empty())
                            .count(),
                    }
                } else {
                    crate::runtime::metadata::MetadataFreezeSnapshot {
                        has_file: false,
                        sha256: None,
                        bytes: 0,
                        scopes: 0,
                    }
                };

                // Transition write-freeze state machine Frozen -> Captured (verifies still active & non-expired).
                verify_frozen(diag, "before_mark_captured")?;
                diag.enter("mark_captured");
                let captured = product
                    .writes
                    .mark_backup_captured(&owner, generation)
                    .map_err(|e| e.message)?;
                diag.last_verified_remaining_ms = Some(captured.remaining_ms);

                diag.enter("store_capture");
                {
                    let mut v2 = product.backup_v2.lock();
                    let session = v2
                        .node_sessions
                        .get_mut(&(cut_id, attempt))
                        .ok_or_else(|| "missing V2 backup session after CaptureV2".to_owned())?;
                    session.captured = Some(CapturedPayloadSpec {
                        cut_point: archived_raft.cut_point,
                        cut_point_sha256: archived_raft.cut_point_sha256.clone(),
                        metadata_snapshot,
                        tablets: receipt_tablets.clone(),
                        expected_files,
                    });
                }

                let abs_dir =
                    std::fs::canonicalize(&snap_dir).unwrap_or_else(|_| snap_dir.clone());
                Ok(BackupRpcReply::CapturedV2(NodeCapturedSummaryV2 {
                    node_id: my_id,
                    generation,
                    snapshot_dir: abs_dir.display().to_string(),
                    cut_point_sha256: archived_raft.cut_point_sha256,
                    files,
                    bytes,
                    tablets: receipt_tablets,
                }))
            }),

            BackupRpcRequest::CheckV2 {
                cut_id,
                attempt,
                nonce,
                generation,
                expected_cut_point_sha256,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                self.verify_v2_session_peer(&cut_id, &attempt, &nonce, generation, peer)?;
                let ctrl = product
                    .backup_control
                    .as_ref()
                    .ok_or_else(|| "backup control callbacks unavailable".to_owned())?;
                if !self.metadata_gate.is_frozen_by(&attempt) {
                    return Err("metadata freeze expired before CheckV2".into());
                }
                let owner = BackupFreezeOwner {
                    cut_id: cut_id.clone(),
                    attempt: attempt.clone(),
                    nonce,
                };
                // Proves continuous freeze from Frozen through Capture to Check (Captured -> Checked).
                let checked_receipt = product
                    .writes
                    .check_backup_freeze(&owner, generation)
                    .map_err(|e| e.message)?;
                // Verify K1 == K0 on live Raft state.
                let genesis_peers = self.canonical_genesis_peers()?;
                let k1 = (ctrl.local_inspection)(
                    &product.cluster_name,
                    self.config.tablet_count,
                    &genesis_peers,
                )?;
                if k1.cut_point_sha256 != expected_cut_point_sha256 {
                    return Err(format!(
                        "node-{my_id} cut point K1 moved before CheckV2 (expected {expected_cut_point_sha256}, got {})",
                        k1.cut_point_sha256
                    ));
                }
                {
                    let mut v2 = product.backup_v2.lock();
                    if let Some(session) = v2.node_sessions.get_mut(&(cut_id, attempt)) {
                        session.checked = true;
                    }
                }
                Ok(BackupRpcReply::CheckedV2 {
                    node_id: my_id,
                    generation: checked_receipt.generation,
                    cut_point_sha256: k1.cut_point_sha256,
                    remaining_ms: checked_receipt.remaining_ms,
                })
            }

            BackupRpcRequest::ReleaseV2 {
                cut_id,
                attempt,
                nonce,
                generation,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                let owner = BackupFreezeOwner {
                    cut_id,
                    attempt: attempt.clone(),
                    nonce,
                };
                let w_rel = product.writes.release_backup(&owner, generation);
                let released_at = Instant::now();
                let m_rel = self.unfreeze_local_metadata(&attempt);
                let maint_rel = product.maintenance_gate.resume(&attempt);
                // The coordinator dispatches its own ReleaseV2 locally. Its guard owns
                // the proposal barrier until all node releases have joined. A remote
                // standalone BarrierV2 still pairs with a remote ReleaseV2.
                let b_rel = peer != my_id
                    && product
                        .backup_control
                        .as_ref()
                        .is_some_and(|ctrl| (ctrl.release_barrier)(&attempt));
                if w_rel {
                    metrics::record_release(product, &owner, released_at);
                }
                Ok(BackupRpcReply::ReleasedV2 {
                    released: w_rel || m_rel || maint_rel || b_rel,
                })
            }

            BackupRpcRequest::FinalizeV2 {
                cut_id,
                attempt,
                nonce,
                generation,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                self.verify_v2_session_peer(&cut_id, &attempt, &nonce, generation, peer)?;

                let spawn_job = {
                    let v2 = product.backup_v2.lock();
                    let session = v2
                        .node_sessions
                        .get(&(cut_id.clone(), attempt.clone()))
                        .ok_or_else(|| "missing V2 backup session for FinalizeV2".to_owned())?;
                    if !session.checked {
                        return Err("cannot finalize snapshot before CheckV2 succeeded".into());
                    }
                    let captured = session
                        .captured
                        .clone()
                        .ok_or_else(|| "missing captured payload metadata for FinalizeV2".to_owned())?;
                    let mut slot = session.finalize_slot.lock();
                    match &*slot {
                        NodeFinalizeSlot::Complete(summary) => {
                            return Ok(BackupRpcReply::FinalizeCompleteV2(summary.clone()));
                        }
                        NodeFinalizeSlot::Failed(err) => {
                            return Ok(BackupRpcReply::FinalizeFailedV2 { error: err.clone() });
                        }
                        NodeFinalizeSlot::Pending => None,
                        NodeFinalizeSlot::NotStarted => {
                            *slot = NodeFinalizeSlot::Pending;
                            Some((
                                session.snap_dir.clone(),
                                session.ca_sha256.clone(),
                                session.leaf_spki_sha256.clone(),
                                captured,
                                Arc::clone(&session.finalize_slot),
                            ))
                        }
                    }
                };

                if let Some((snap_dir, ca_sha, leaf_sha, captured, slot)) = spawn_job {
                    let cut_id_bg = cut_id;
                    let attempt_bg = attempt.clone();
                    let nonce_bg = nonce;
                    std::thread::Builder::new()
                        .name(format!("hw-backup-finalize-{my_id}"))
                        .spawn(move || {
                            let res = finalize_node_snapshot_v2(
                                &snap_dir,
                                &cut_id_bg,
                                &attempt_bg,
                                my_id,
                                &nonce_bg,
                                generation,
                                &ca_sha,
                                &leaf_sha,
                                &captured,
                            );
                            let mut guard = slot.lock();
                            *guard = match res {
                                Ok(summary) => NodeFinalizeSlot::Complete(summary),
                                Err(err) => NodeFinalizeSlot::Failed(err),
                            };
                        })
                        .map_err(|e| format!("spawn finalize worker: {e}"))?;
                }
                Ok(BackupRpcReply::FinalizePendingV2 { attempt })
            }

            BackupRpcRequest::FinalizeStatusV2 {
                cut_id,
                attempt,
                nonce,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                let slot = {
                    let v2 = product.backup_v2.lock();
                    let session = v2
                        .node_sessions
                        .get(&(cut_id, attempt.clone()))
                        .ok_or_else(|| "unknown V2 backup session for FinalizeStatusV2".to_owned())?;
                    if session.owner.nonce != nonce {
                        return Err("FinalizeStatusV2 nonce mismatch".into());
                    }
                    Arc::clone(&session.finalize_slot)
                };
                let state = slot.lock().clone();
                match state {
                    NodeFinalizeSlot::NotStarted | NodeFinalizeSlot::Pending => {
                        Ok(BackupRpcReply::FinalizePendingV2 { attempt })
                    }
                    NodeFinalizeSlot::Complete(summary) => {
                        Ok(BackupRpcReply::FinalizeCompleteV2(summary))
                    }
                    NodeFinalizeSlot::Failed(error) => Ok(BackupRpcReply::FinalizeFailedV2 { error }),
                }
            }

            BackupRpcRequest::AbortV2 {
                cut_id,
                attempt,
                nonce,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                let owner = BackupFreezeOwner {
                    cut_id: cut_id.clone(),
                    attempt: attempt.clone(),
                    nonce: nonce.clone(),
                };
                let released = product.writes.release_backup(&owner, None);
                let released_at = Instant::now();
                let _ = self.unfreeze_local_metadata(&attempt);
                let _ = product.maintenance_gate.resume(&attempt);
                let expected_inode = {
                    let mut v2 = product.backup_v2.lock();
                    if released {
                        v2.metrics.released(&owner, released_at);
                    }
                    v2.node_sessions
                        .remove(&(cut_id.clone(), attempt.clone()))
                        .filter(|s| s.owner.nonce == nonce)
                        .map(|s| s.snap_dir_inode)
                };
                let _op = product.backup_op_lock.lock();
                let removed = remove_owned_v2_dir(
                    &self.config.cluster_dir,
                    &cut_id,
                    &attempt,
                    my_id,
                    &nonce,
                    expected_inode,
                    true,
                )?;
                Ok(BackupRpcReply::AbortedV2 { removed })
            }

            BackupRpcRequest::CleanupV2 {
                cut_id,
                attempt,
                nonce,
            } => {
                validate_cut_id(&cut_id)?;
                validate_hex_token("attempt", &attempt)?;
                validate_hex_token("nonce", &nonce)?;
                let expected_inode = {
                    let mut v2 = product.backup_v2.lock();
                    v2.node_sessions
                        .remove(&(cut_id.clone(), attempt.clone()))
                        .filter(|s| s.owner.nonce == nonce)
                        .map(|s| s.snap_dir_inode)
                };
                let _op = product.backup_op_lock.lock();
                let removed = remove_owned_v2_dir(
                    &self.config.cluster_dir,
                    &cut_id,
                    &attempt,
                    my_id,
                    &nonce,
                    expected_inode,
                    false,
                )?;
                Ok(BackupRpcReply::CleanedV2 { removed })
            }

            BackupRpcRequest::CoordinateCutV2 { cut_id, wait_ms } => {
                let data = self
                    .coordinate_cut_v2(cut_id, wait_ms, call)
                    .map_err(|e| e.message)?;
                Ok(BackupRpcReply::CoordinatedV2(data))
            }

            BackupRpcRequest::CoordinateStatusV2 { attempt } => {
                let data = self
                    .poll_online_backup_cut_v2(attempt)
                    .map_err(|e| e.message)?;
                Ok(BackupRpcReply::CoordinatedV2(data))
            }

            BackupRpcRequest::CoordinateCleanupV2 {
                cut_id,
                attempt,
                nodes,
            } => {
                let data = self
                    .cleanup_online_backup_v2(cut_id, attempt, nodes)
                    .map_err(|e| e.message)?;
                Ok(BackupRpcReply::CoordinatedV2(data))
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

    fn verify_v2_session_peer(
        &self,
        cut_id: &str,
        attempt: &str,
        nonce: &str,
        generation: u64,
        peer: u64,
    ) -> Result<metrics::BackupMetrics, String> {
        let product = self.product().map_err(|e| e.message)?;
        let v2 = product.backup_v2.lock();
        let session = v2
            .node_sessions
            .get(&(cut_id.to_owned(), attempt.to_owned()))
            .ok_or_else(|| format!("unknown backup V2 session {cut_id}/{attempt}"))?;
        if session.owner.nonce != nonce || session.generation != generation {
            return Err("backup V2 session owner nonce or generation mismatch".into());
        }
        if peer != 0 && peer != session.coordinator_node_id {
            return Err(format!(
                "backup V2 RPC peer {peer} does not match session coordinator {}",
                session.coordinator_node_id
            ));
        }
        // Reuse this lookup. Freezing must not reacquire the session lock after draining writes.
        Ok(v2.metrics.clone())
    }

    fn find_backup_leader(&self) -> Result<u64, ClusterHttpError> {
        let Some(product) = &self.product else {
            return Err(ClusterHttpError::bad_data(
                "online backup requires multi-process product mode",
            ));
        };
        if let Some(ctrl) = &product.backup_control {
            if let Some(leader) = (ctrl.current_leader)() {
                return Ok(leader);
            }
        }
        let peer_statuses = self.collect_product_peer_statuses(product);
        let addresses = product.rpc.addresses();
        let mut best: Option<((u64, bool, u64), u64)> = None;
        for (&peer_id, st_opt) in &peer_statuses {
            let Some(raft) = st_opt.as_ref().and_then(|st| st.get("raft")) else {
                continue;
            };
            let Some(leader) = raft.get("leader").and_then(serde_json::Value::as_u64) else {
                continue;
            };
            if leader == 0 || !addresses.contains_key(&leader) {
                continue;
            }
            let term = raft
                .get("term")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let catalog_ver = raft
                .get("catalog_version")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let rank = (term, leader == peer_id, catalog_ver);
            if best.is_none_or(|(prev_rank, _)| rank > prev_rank) {
                best = Some((rank, leader));
            }
        }
        if let Some((_, leader)) = best {
            return Ok(leader);
        }
        Err(ClusterHttpError::unavailable(
            "Raft leader unavailable for online backup coordination",
        ))
    }

    fn call_node_backup_rpc(
        &self,
        target: u64,
        req: &BackupRpcRequest,
    ) -> Result<BackupRpcReply, String> {
        self.call_cut_rpc(target, req).map_err(|(_, err)| err)
    }

    fn call_cut_rpc(
        &self,
        target: u64,
        req: &BackupRpcRequest,
    ) -> Result<BackupRpcReply, (CutFailure, String)> {
        let Some(product) = &self.product else {
            return Err((
                CutFailure::node("no_product", target),
                "online backup requires multi-process product mode".into(),
            ));
        };
        if target == product.rpc.id && self.nodes.contains_key(&NodeId(target)) {
            return self
                .execute_local_backup_rpc(product.rpc.id, req.clone(), None)
                .map_err(|err| (CutFailure::node("local_error", target), err));
        }
        // Split PeerRpc::call at the decode boundary so a transport error
        // cannot be mistaken for a refusal from the requested node.
        let body = product
            .rpc
            .call_reply_bytes(target, peer_rpc::BACKUP_SNAPSHOT, req)
            .map_err(|e| {
                let kind = if e.kind() == io::ErrorKind::TimedOut {
                    "rpc_timeout"
                } else {
                    "rpc_io_error"
                };
                (
                    CutFailure::node(kind, target),
                    format!("node-{target}: {e}"),
                )
            })?;
        peer_rpc::decode_reply(&body).map_err(|e| {
            // A deadline reply can also mean cancellation. Only the receiving
            // coordinator observes its own stream and registration boundary.
            let detail = e.to_string();
            let kind = match e.kind() {
                io::ErrorKind::Other if detail == "peer RPC deadline exceeded" => {
                    "rpc_deadline_reply"
                }
                io::ErrorKind::Other => "rpc_error_reply",
                _ => "invalid_reply",
            };
            (
                CutFailure::node(kind, target),
                format!("node-{target}: {detail}"),
            )
        })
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

    /// Initiates a V2 online consistent backup cut (`POST /api/v1/cluster/backup/v2/cut`).
    /// Forwards to the Raft leader if called on a follower or stateless gateway.
    pub(crate) fn start_online_backup_cut_v2(
        &self,
        requested_cut_id: Option<String>,
        wait_ms: Option<u64>,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        self.coordinate_cut_v2(requested_cut_id, wait_ms, None)
    }

    fn coordinate_cut_v2(
        &self,
        requested_cut_id: Option<String>,
        wait_ms: Option<u64>,
        call: Option<&peer_rpc::AdminCall>,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let Some(product) = &self.product else {
            return Err(ClusterHttpError::bad_data(
                "online backup requires multi-process product mode",
            ));
        };
        if let Some(id) = &requested_cut_id {
            validate_cut_id(id).map_err(ClusterHttpError::bad_data)?;
        }
        let mut diag = CutDiagnostic::start("dispatch");
        let cleanup = CutCleanup::default();
        self.run_cut_v2(
            product,
            requested_cut_id,
            wait_ms,
            call,
            &mut diag,
            &cleanup,
        )
        .inspect_err(|err| diag.warn(product.rpc.id, err.status_code, call, &cleanup))
    }

    fn run_cut_v2(
        &self,
        product: &ProductRuntime,
        requested_cut_id: Option<String>,
        wait_ms: Option<u64>,
        call: Option<&peer_rpc::AdminCall>,
        diag: &mut CutDiagnostic,
        cleanup: &CutCleanup,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let check_dispatch = |failure: &mut CutFailure| {
            if call.is_some_and(peer_rpc::AdminCall::expired) {
                *failure = CutFailure::expired(call);
                return Err(ClusterHttpError::unavailable("peer RPC deadline exceeded"));
            }
            Ok(())
        };
        check_dispatch(&mut diag.failure)?;
        diag.enter("find_leader");
        let leader = self.find_backup_leader()?;
        check_dispatch(&mut diag.failure)?;
        if leader != product.rpc.id || !self.nodes.contains_key(&NodeId(product.rpc.id)) {
            diag.enter("CoordinateCutV2");
            diag.registration = "unknown";
            let req = BackupRpcRequest::CoordinateCutV2 {
                cut_id: requested_cut_id,
                wait_ms,
            };
            return match self.call_cut_rpc(leader, &req) {
                Ok(BackupRpcReply::CoordinatedV2(data)) => Ok(data),
                Ok(other) => {
                    diag.failure = CutFailure::node("unexpected_reply", leader);
                    Err(ClusterHttpError::internal(format!(
                        "unexpected V2 coordination reply from leader node-{leader}: {other:?}"
                    )))
                }
                Err((failure, err)) => {
                    diag.failure = failure;
                    Err(ClusterHttpError::unavailable(err))
                }
            };
        }

        // Forwarding and status requests never own an attempt. Until registration, any
        // early exit here is a local coordination failure, including a failed pre-check.
        diag.enter("pre_inspection");
        let observation = metrics::CoordinatorAttempt::start(product);
        let ctrl = product.backup_control.as_ref().ok_or_else(|| {
            ClusterHttpError::internal("backup control callbacks missing on leader")
        })?;
        let cut_id = requested_cut_id.unwrap_or_else(default_cut_id);
        let attempt = random_hex_128();
        let genesis_peers = self
            .canonical_genesis_peers()
            .map_err(ClusterHttpError::internal)?;

        // Pre-check local catalog/membership stability to discover N.
        let pre_inspect = (ctrl.local_inspection)(
            &product.cluster_name,
            self.config.tablet_count,
            &genesis_peers,
        )
        .map_err(ClusterHttpError::unavailable)?;
        let nodes = pre_inspect.cut_point.active_node_ids.clone();

        // Phase 0: zero-side-effect V2 capability probe across all active nodes N.
        diag.enter("ProbeCapabilitiesV2");
        let mut source_ca_sha256: Option<String> = None;
        let mut leaf_spki_by_node = BTreeMap::new();
        for (nid, res) in self.fanout_backup_rpc(&nodes, &BackupRpcRequest::ProbeCapabilitiesV2) {
            match res {
                Ok(BackupRpcReply::CapabilitiesV2 {
                    protocol_version,
                    node_id,
                    ca_sha256,
                    leaf_spki_sha256,
                    ..
                }) => {
                    if protocol_version != BACKUP_PROTOCOL_V2 || node_id != nid {
                        diag.failure = CutFailure::node("capability_mismatch", nid);
                        return Err(ClusterHttpError::unavailable(format!(
                            "node-{nid} does not support backup V2 protocol (version={protocol_version}, id={node_id})"
                        )));
                    }
                    if let Some(existing_ca) = &source_ca_sha256 {
                        if existing_ca != &ca_sha256 {
                            diag.failure.kind = "mixed_ca";
                            return Err(ClusterHttpError::unavailable(format!(
                                "mixed CA detected on node-{nid} during backup V2 probe"
                            )));
                        }
                    } else {
                        source_ca_sha256 = Some(ca_sha256);
                    }
                    leaf_spki_by_node.insert(nid, leaf_spki_sha256);
                }
                Ok(other) => {
                    diag.failure = CutFailure::node("unexpected_reply", nid);
                    return Err(ClusterHttpError::unavailable(format!(
                        "unexpected capability probe reply from node-{nid}: {other:?}"
                    )));
                }
                Err(err) => {
                    diag.failure = CutFailure::node("rpc_error", nid);
                    return Err(ClusterHttpError::unavailable(format!(
                        "node-{nid} failed V2 capability probe (mixed version or unreachable; refusing fallback): {err}"
                    )));
                }
            }
        }
        let source_ca_sha256 = source_ca_sha256.ok_or_else(|| {
            ClusterHttpError::unavailable("no nodes answered V2 capability probe")
        })?;

        // Phase 1: per-node exclusive ReserveV2 with unique 128-bit nonce.
        // A slow read-only probe can outlive RPC 37.
        check_dispatch(&mut diag.failure)?;
        diag.enter("ReserveV2");
        let mut nonces: BTreeMap<u64, String> = BTreeMap::new();
        for &nid in &nodes {
            nonces.insert(nid, random_hex_128());
        }
        let mut reserved: BTreeMap<u64, (u64, String)> = BTreeMap::new();
        let mut reserve_err: Option<String> = None;
        std::thread::scope(|scope| {
            let handles: Vec<_> = nodes
                .iter()
                .copied()
                .map(|nid| {
                    let req = BackupRpcRequest::ReserveV2 {
                        cut_id: cut_id.clone(),
                        attempt: attempt.clone(),
                        nonce: nonces[&nid].clone(),
                        coordinator_node_id: leader,
                        lease_ms: DEFAULT_FREEZE_LEASE_MS,
                    };
                    scope.spawn(move || (nid, self.call_cut_rpc(nid, &req)))
                })
                .collect();
            for h in handles {
                match h.join() {
                    Ok((
                        nid,
                        Ok(BackupRpcReply::ReservedV2 {
                            node_id,
                            generation,
                            snapshot_dir,
                            ..
                        }),
                    )) if node_id == nid => {
                        reserved.insert(nid, (generation, snapshot_dir));
                    }
                    Ok((nid, Ok(other))) => {
                        reserve_err.get_or_insert_with(|| {
                            diag.failure = CutFailure::node("unexpected_reply", nid);
                            format!("unexpected ReserveV2 reply from node-{nid}: {other:?}")
                        });
                    }
                    Ok((nid, Err((failure, err)))) => {
                        reserve_err.get_or_insert_with(|| {
                            diag.failure = failure;
                            format!("ReserveV2 failed on node-{nid}: {err}")
                        });
                    }
                    Err(_) => {
                        reserve_err.get_or_insert_with(|| {
                            diag.failure.kind = "worker_panic";
                            "ReserveV2 worker panicked".to_owned()
                        });
                    }
                }
            }
        });
        // Only confirmed reservations belong to this attempt. Finish each round
        // and preserve its first error before checking the forwarding stream.
        let abort_reserved =
            || self.abort_reserved_nodes_v2(&cut_id, &attempt, &reserved, &nonces, cleanup);
        if let Some(err) = reserve_err {
            abort_reserved();
            return Err(ClusterHttpError::unavailable(err));
        }
        if let Err(err) = check_dispatch(&mut diag.failure) {
            abort_reserved();
            return Err(err);
        }

        // Phase 2: close leader ProposalAdmissionGate, drain in-flight proposals, write_blank -> L & K0.
        diag.enter("begin_barrier");
        let freeze_started = Instant::now();
        let (leader_term, barrier_l) =
            match (ctrl.begin_barrier)(&attempt, Duration::from_millis(DEFAULT_FREEZE_LEASE_MS)) {
                Ok(v) => v,
                Err(err) => {
                    abort_reserved();
                    return Err(ClusterHttpError::unavailable(format!(
                        "backup catalog barrier failed: {err}"
                    )));
                }
            };

        let release_guard = ReleaseGuardV2 {
            runtime: self,
            control: ctrl,
            cut_id: &cut_id,
            attempt: &attempt,
            reserved: &reserved,
            nonces: &nonces,
            cleanup,
            release_sent: false,
        };

        // The guard owns release and abort even when the stream is gone.
        check_dispatch(&mut diag.failure)?;
        diag.enter("barrier_inspection");
        let k0_inspect: BackupRaftInspection = (ctrl.local_inspection)(
            &product.cluster_name,
            self.config.tablet_count,
            &genesis_peers,
        )
        .map_err(ClusterHttpError::unavailable)?;
        if k0_inspect.cut_point.active_node_ids != nodes {
            return Err(ClusterHttpError::unavailable(
                "active storage node set changed between probe and barrier; retry",
            ));
        }
        let barrier_cut_log_id = BackupCutLogId::from(barrier_l);

        // Phase 3: FreezeV2 in parallel across all N nodes.
        check_dispatch(&mut diag.failure)?;
        diag.enter("FreezeV2");
        let mut all_primary_commits: BTreeMap<u64, (u64, u64, u64)> = BTreeMap::new();
        let mut metadata_by_node: BTreeMap<u64, crate::runtime::metadata::MetadataFreezeSnapshot> =
            BTreeMap::new();
        let mut freeze_err: Option<String> = None;
        std::thread::scope(|scope| {
            let handles: Vec<_> = nodes
                .iter()
                .copied()
                .map(|nid| {
                    let req = BackupRpcRequest::FreezeV2 {
                        cut_id: cut_id.clone(),
                        attempt: attempt.clone(),
                        nonce: nonces[&nid].clone(),
                        generation: reserved[&nid].0,
                        expected_barrier_log_id: barrier_cut_log_id,
                        expected_cut_point_sha256: k0_inspect.cut_point_sha256.clone(),
                        lease_ms: DEFAULT_FREEZE_LEASE_MS,
                    };
                    scope.spawn(move || (nid, self.call_cut_rpc(nid, &req)))
                })
                .collect();
            for h in handles {
                match h.join() {
                    Ok((
                        nid,
                        Ok(BackupRpcReply::FrozenV2 {
                            node_id,
                            generation,
                            cut_point_sha256,
                            primary_commits,
                            metadata_snapshot,
                            ..
                        }),
                    )) if node_id == nid
                        && generation == reserved[&nid].0
                        && cut_point_sha256 == k0_inspect.cut_point_sha256 =>
                    {
                        metadata_by_node.insert(nid, metadata_snapshot);
                        for (tid, ep, seq) in primary_commits {
                            if all_primary_commits.insert(tid, (nid, ep, seq)).is_some() {
                                freeze_err.get_or_insert_with(|| {
                                    format!("duplicate primary watermark reported for tablet {tid}")
                                });
                            }
                        }
                    }
                    Ok((nid, Ok(other))) => {
                        freeze_err.get_or_insert_with(|| {
                            diag.failure = CutFailure::node("unexpected_reply", nid);
                            format!("unexpected FreezeV2 reply from node-{nid}: {other:?}")
                        });
                    }
                    Ok((nid, Err((failure, err)))) => {
                        freeze_err.get_or_insert_with(|| {
                            diag.failure = failure;
                            format!("FreezeV2 failed on node-{nid}: {err}")
                        });
                    }
                    Err(_) => {
                        freeze_err.get_or_insert_with(|| {
                            diag.failure.kind = "worker_panic";
                            "FreezeV2 worker panicked".to_owned()
                        });
                    }
                }
            }
        });
        if let Some(err) = freeze_err {
            return Err(ClusterHttpError::unavailable(err));
        }

        // Event T: last valid FrozenV2 received, before first HintsChunkV2/CaptureV2.
        let t_observed_ms = now_unix_ms();

        // Validate every expected tablet has an authoritative primary watermark from the right node
        // and construct per-node local secondary hints.
        diag.enter("validate_watermarks");
        let mut hints_by_node: BTreeMap<u64, Vec<(u64, u64, u64)>> =
            nodes.iter().map(|&nid| (nid, Vec::new())).collect();
        for exp in &k0_inspect.expected_tablets {
            let Some(&(sender, ep, seq)) = all_primary_commits.get(&exp.tablet_id) else {
                return Err(ClusterHttpError::unavailable(format!(
                    "missing frozen primary watermark for expected tablet {}",
                    exp.tablet_id
                )));
            };
            if sender != exp.primary || ep != exp.epoch || seq < exp.committed_seq {
                diag.failure = CutFailure::node("watermark_mismatch", sender);
                return Err(ClusterHttpError::unavailable(format!(
                    "frozen primary watermark mismatch for tablet {}: got (node={sender}, epoch={ep}, seq={seq}), expected (node={}, epoch={}, seq>={})",
                    exp.tablet_id, exp.primary, exp.epoch, exp.committed_seq
                )));
            }
            if let Some(sec) = exp.secondary {
                if let Some(list) = hints_by_node.get_mut(&sec) {
                    list.push((exp.tablet_id, ep, seq));
                }
            }
        }
        if all_primary_commits.len() != k0_inspect.expected_tablets.len() {
            return Err(ClusterHttpError::unavailable(
                "unexpected extra primary watermarks outside expected catalog tablets",
            ));
        }

        // Phase 4: each frozen node owns its assembler. Keep one ordered stream per
        // nonempty node and compute the full-list digests one at a time here.
        diag.enter("HintsChunkV2");
        let mut hints_sha_by_node = BTreeMap::new();
        let stopped = AtomicBool::new(false);
        let send_chunk =
            |nid, chunk: Result<BackupRpcRequest, String>, failure: &mut CutFailure| {
                let req = chunk.map_err(ClusterHttpError::internal)?;
                check_dispatch(failure)?;
                match self.call_cut_rpc(nid, &req) {
                    Ok(BackupRpcReply::HintsAckV2 { .. }) => Ok(()),
                    Ok(other) => {
                        failure.kind = "unexpected_reply";
                        Err(ClusterHttpError::unavailable(format!(
                            "unexpected HintsChunkV2 reply from node-{nid}: {other:?}"
                        )))
                    }
                    Err((cause, err)) => {
                        *failure = cause;
                        Err(ClusterHttpError::unavailable(format!(
                            "HintsChunkV2 failed on node-{nid}: {err}"
                        )))
                    }
                }
            };
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(hints_by_node.len());
            let stopped = &stopped;
            for (&nid, list) in &mut hints_by_node {
                if stopped.load(Ordering::Acquire) {
                    break;
                }
                list.sort_unstable_by_key(|&(tid, _, _)| tid);
                let (digest, chunks) = build_sharded_hints_chunks(
                    &cut_id,
                    &attempt,
                    &nonces[&nid],
                    reserved[&nid].0,
                    list,
                );
                hints_sha_by_node.insert(nid, digest);
                if list.is_empty() {
                    continue;
                }
                let worker = scope.spawn(move || {
                    let mut failure = CutFailure::node("encode", nid);
                    let sent = chunks
                        .take_while(|_| !stopped.load(Ordering::Acquire))
                        .try_for_each(|req| send_chunk(nid, req, &mut failure))
                        .inspect_err(|_| stopped.store(true, Ordering::Release));
                    (failure, sent)
                });
                handles.push((nid, worker));
            }
            // Join in node order before Capture or guard cleanup, retaining the first error.
            let mut result = Ok(());
            for (nid, worker) in handles {
                let (failure, sent) = worker.join().unwrap_or_else(|_| {
                    (
                        CutFailure::node("worker_panic", nid),
                        Err(ClusterHttpError::unavailable(format!(
                            "HintsChunkV2 worker panicked on node-{nid}"
                        ))),
                    )
                });
                if result.is_ok() && sent.is_err() {
                    diag.failure = failure;
                }
                result = result.and(sent);
            }
            result
        })?;

        // Phase 5: CaptureV2 in parallel across all N nodes.
        check_dispatch(&mut diag.failure)?;
        diag.enter("CaptureV2");
        let mut captured_by_node: BTreeMap<u64, NodeCapturedSummaryV2> = BTreeMap::new();
        let mut capture_err: Option<String> = None;
        std::thread::scope(|scope| {
            let handles: Vec<_> = nodes
                .iter()
                .copied()
                .map(|nid| {
                    let req = BackupRpcRequest::CaptureV2 {
                        cut_id: cut_id.clone(),
                        attempt: attempt.clone(),
                        nonce: nonces[&nid].clone(),
                        generation: reserved[&nid].0,
                        expected_hints_sha256: hints_sha_by_node[&nid].clone(),
                        expected_cut_point_sha256: k0_inspect.cut_point_sha256.clone(),
                    };
                    scope.spawn(move || (nid, self.call_cut_rpc(nid, &req)))
                })
                .collect();
            for h in handles {
                match h.join() {
                    Ok((nid, Ok(BackupRpcReply::CapturedV2(summary))))
                        if summary.node_id == nid
                            && summary.generation == reserved[&nid].0
                            && summary.cut_point_sha256 == k0_inspect.cut_point_sha256 =>
                    {
                        captured_by_node.insert(nid, summary);
                    }
                    Ok((nid, Ok(other))) => {
                        capture_err.get_or_insert_with(|| {
                            diag.failure = CutFailure::node("unexpected_reply", nid);
                            format!("unexpected CaptureV2 reply from node-{nid}: {other:?}")
                        });
                    }
                    Ok((nid, Err((failure, err)))) => {
                        capture_err.get_or_insert_with(|| {
                            diag.failure = failure;
                            format!("CaptureV2 failed on node-{nid}: {err}")
                        });
                    }
                    Err(_) => {
                        capture_err.get_or_insert_with(|| {
                            diag.failure.kind = "worker_panic";
                            "CaptureV2 worker panicked".to_owned()
                        });
                    }
                }
            }
        });
        if let Some(err) = capture_err {
            return Err(ClusterHttpError::unavailable(err));
        }

        // Phase 6: CheckV2 across ALL N nodes (ONLY after ALL nodes finished CaptureV2!),
        // proving continuous freeze from T through the cluster's last Capture + K1 == K0.
        check_dispatch(&mut diag.failure)?;
        diag.enter("CheckV2");
        let mut check_err: Option<String> = None;
        std::thread::scope(|scope| {
            let handles: Vec<_> = nodes
                .iter()
                .copied()
                .map(|nid| {
                    let req = BackupRpcRequest::CheckV2 {
                        cut_id: cut_id.clone(),
                        attempt: attempt.clone(),
                        nonce: nonces[&nid].clone(),
                        generation: reserved[&nid].0,
                        expected_cut_point_sha256: k0_inspect.cut_point_sha256.clone(),
                    };
                    scope.spawn(move || (nid, self.call_cut_rpc(nid, &req)))
                })
                .collect();
            for h in handles {
                match h.join() {
                    Ok((
                        nid,
                        Ok(BackupRpcReply::CheckedV2 {
                            node_id,
                            generation,
                            cut_point_sha256,
                            ..
                        }),
                    )) if node_id == nid
                        && generation == reserved[&nid].0
                        && cut_point_sha256 == k0_inspect.cut_point_sha256 => {}
                    Ok((nid, Ok(other))) => {
                        check_err.get_or_insert_with(|| {
                            diag.failure = CutFailure::node("unexpected_reply", nid);
                            format!("unexpected CheckV2 reply from node-{nid}: {other:?}")
                        });
                    }
                    Ok((nid, Err((failure, err)))) => {
                        check_err.get_or_insert_with(|| {
                            diag.failure = failure;
                            format!("CheckV2 failed on node-{nid}: {err}")
                        });
                    }
                    Err(_) => {
                        check_err.get_or_insert_with(|| {
                            diag.failure.kind = "worker_panic";
                            "CheckV2 worker panicked".to_owned()
                        });
                    }
                }
            }
        });
        if let Some(err) = check_err {
            return Err(ClusterHttpError::unavailable(err));
        }

        // Leader final ReadIndex + term + proposal barrier + L verification.
        check_dispatch(&mut diag.failure)?;
        diag.enter("verify_barrier");
        if let Err(err) = (ctrl.verify_barrier)(&attempt, leader_term, barrier_l) {
            return Err(ClusterHttpError::unavailable(format!(
                "leader final barrier verification failed: {err}"
            )));
        }

        // Phase 7: immediately release writes, metadata, maintenance, and catalog barrier BEFORE hashing.
        diag.enter("ReleaseV2");
        release_guard.finish().map_err(|(failure, err)| {
            diag.failure = failure;
            ClusterHttpError::unavailable(err)
        })?;
        let unfrozen_at_ms = now_unix_ms();
        let freeze_ms = freeze_started.elapsed().as_millis() as u64;
        observation.released(freeze_ms);

        // Cross-check captured tablet alignment against expected_tablets before triggering Finalize.
        diag.enter("validate_tablets");
        if let Err(err) = validate_captured_tablets_v2(
            &k0_inspect.expected_tablets,
            k0_inspect.rf,
            &captured_by_node,
            &mut diag.failure,
        ) {
            abort_reserved();
            return Err(ClusterHttpError::unavailable(err));
        }

        // Phase 8: register coordinator job and kick off async FinalizeV2 on all N nodes.
        diag.enter("register");
        let mut pending_nodes = BTreeMap::new();
        for &nid in &nodes {
            let cap = &captured_by_node[&nid];
            let meta = metadata_by_node.get(&nid);
            pending_nodes.insert(
                nid,
                CoordinatorPendingNode {
                    node_id: nid,
                    nonce: nonces[&nid].clone(),
                    generation: reserved[&nid].0,
                    cut_point_sha256: cap.cut_point_sha256.clone(),
                    has_cluster_meta: meta.is_some_and(|m| m.has_file),
                    cluster_meta_sha256: meta.and_then(|m| m.sha256.clone()),
                    finalized: None,
                },
            );
        }
        {
            let mut v2 = product.backup_v2.lock();
            // Release or this lock may have outlived the caller. Abort needs
            // the same lock locally. Once registered, Finalize owns the job.
            if let Err(err) = check_dispatch(&mut diag.failure) {
                drop(v2);
                abort_reserved();
                return Err(err);
            }
            v2.prune_old_sessions();
            v2.coordinator_jobs.insert(
                attempt.clone(),
                CoordinatorV2Job {
                    cut_id: cut_id.clone(),
                    attempt: attempt.clone(),
                    cluster: product.cluster_name.clone(),
                    cluster_identity_sha256: k0_inspect.cut_point.cluster_identity_digest.clone(),
                    source_ca_sha256,
                    source_leaf_spki_sha256_by_node: leaf_spki_by_node,
                    rf: k0_inspect.rf,
                    cut_point: k0_inspect.cut_point,
                    cut_point_sha256: k0_inspect.cut_point_sha256,
                    expected_tablets_sha256: k0_inspect.expected_tablets_sha256,
                    leader_node_id: leader,
                    leader_term,
                    t_observed_ms,
                    unfrozen_at_ms,
                    freeze_ms,
                    nodes: pending_nodes,
                    outcome: CoordinatorJobOutcome::Pending,
                    observation: observation.pending(),
                },
            );
        }

        // Trigger async FinalizeV2 across all N nodes.
        diag.registration = "after";
        diag.enter("FinalizeV2");
        std::thread::scope(|scope| {
            let handles: Vec<_> = nodes
                .iter()
                .copied()
                .map(|nid| {
                    let req = BackupRpcRequest::FinalizeV2 {
                        cut_id: cut_id.clone(),
                        attempt: attempt.clone(),
                        nonce: nonces[&nid].clone(),
                        generation: reserved[&nid].0,
                    };
                    scope.spawn(move || (nid, self.call_node_backup_rpc(nid, &req)))
                })
                .collect();
            for h in handles {
                if let Ok((nid, Ok(BackupRpcReply::FinalizeCompleteV2(summary)))) = h.join() {
                    let mut v2 = product.backup_v2.lock();
                    if let Some(job) = v2.coordinator_jobs.get_mut(&attempt) {
                        if let Some(pn) = job.nodes.get_mut(&nid) {
                            pn.finalized = Some(summary);
                        }
                    }
                }
            }
        });

        let mut poll_failed = false;
        let result = poll_finalization_v2(wait_ms, call, || {
            diag.enter("FinalizeStatusV2");
            self.poll_online_backup_cut_v2(attempt.clone())
                .inspect_err(|_| poll_failed = true)
        });
        if result.is_err() && !poll_failed {
            diag.failure = CutFailure::expired(call);
        }
        result
    }

    /// Idempotently polls async Finalize status for `attempt` (`GET/POST /api/v1/cluster/backup/v2/status`).
    pub(crate) fn poll_online_backup_cut_v2(
        &self,
        attempt: String,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let Some(product) = &self.product else {
            return Err(ClusterHttpError::bad_data(
                "online backup requires multi-process product mode",
            ));
        };
        validate_hex_token("attempt", &attempt).map_err(ClusterHttpError::bad_data)?;

        let is_local_job = product
            .backup_v2
            .lock()
            .coordinator_jobs
            .contains_key(&attempt);
        if !is_local_job {
            let leader = self.find_backup_leader()?;
            if leader != product.rpc.id || !self.nodes.contains_key(&NodeId(product.rpc.id)) {
                let req = BackupRpcRequest::CoordinateStatusV2 { attempt };
                return match self.call_node_backup_rpc(leader, &req) {
                    Ok(BackupRpcReply::CoordinatedV2(data)) => Ok(data),
                    Ok(other) => Err(ClusterHttpError::internal(format!(
                        "unexpected V2 status reply from leader node-{leader}: {other:?}"
                    ))),
                    Err(err) => Err(ClusterHttpError::unavailable(err)),
                };
            }
            return Err(ClusterHttpError::bad_data(format!(
                "unknown backup V2 attempt '{attempt}'"
            )));
        }

        // Gather nodes still needing FinalizeStatusV2 polling.
        let (cut_id, to_poll): (String, Vec<(u64, String)>) = {
            let v2 = product.backup_v2.lock();
            let job = v2
                .coordinator_jobs
                .get(&attempt)
                .ok_or_else(|| ClusterHttpError::bad_data("unknown backup V2 attempt"))?;
            match &job.outcome {
                CoordinatorJobOutcome::Complete(receipt) => {
                    return Ok(serde_json::json!({
                        "state": "complete",
                        "cut_id": receipt.cut_id,
                        "attempt": receipt.attempt,
                        "receipt": receipt,
                    }));
                }
                CoordinatorJobOutcome::Failed(err) => {
                    return Ok(serde_json::json!({
                        "state": "failed",
                        "cut_id": job.cut_id,
                        "attempt": job.attempt,
                        "error": err,
                    }));
                }
                CoordinatorJobOutcome::Pending => (
                    job.cut_id.clone(),
                    job.nodes
                        .values()
                        .filter(|n| n.finalized.is_none())
                        .map(|n| (n.node_id, n.nonce.clone()))
                        .collect(),
                ),
            }
        };

        if !to_poll.is_empty() {
            let results: Vec<(u64, Result<BackupRpcReply, String>)> = std::thread::scope(|scope| {
                let handles: Vec<_> = to_poll
                    .iter()
                    .map(|(nid, nonce)| {
                        let nid = *nid;
                        let req = BackupRpcRequest::FinalizeStatusV2 {
                            cut_id: cut_id.clone(),
                            attempt: attempt.clone(),
                            nonce: nonce.clone(),
                        };
                        scope.spawn(move || (nid, self.call_node_backup_rpc(nid, &req)))
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| match h.join() {
                        Ok(v) => v,
                        Err(_) => (0, Err("FinalizeStatusV2 worker panicked".into())),
                    })
                    .collect()
            });

            let mut v2 = product.backup_v2.lock();
            if let Some(job) = v2.coordinator_jobs.get_mut(&attempt) {
                for (nid, res) in results {
                    match res {
                        Ok(BackupRpcReply::FinalizeCompleteV2(summary)) => {
                            if let Some(pn) = job.nodes.get_mut(&nid) {
                                pn.finalized = Some(summary);
                            }
                        }
                        Ok(BackupRpcReply::FinalizePendingV2 { .. }) => {}
                        Ok(BackupRpcReply::FinalizeFailedV2 { error }) => {
                            job.outcome = CoordinatorJobOutcome::Failed(format!(
                                "finalize failed on node-{nid}: {error}"
                            ));
                            break;
                        }
                        Ok(other) => {
                            job.outcome = CoordinatorJobOutcome::Failed(format!(
                                "unexpected FinalizeStatusV2 reply from node-{nid}: {other:?}"
                            ));
                            break;
                        }
                        Err(err) => {
                            job.outcome = CoordinatorJobOutcome::Failed(format!(
                                "FinalizeStatusV2 RPC failed on node-{nid}: {err}"
                            ));
                            break;
                        }
                    }
                }
                job.observation.observe(&job.outcome);
            }
        }

        let mut v2 = product.backup_v2.lock();
        let job = v2
            .coordinator_jobs
            .get_mut(&attempt)
            .ok_or_else(|| ClusterHttpError::bad_data("unknown backup V2 attempt"))?;
        if matches!(job.outcome, CoordinatorJobOutcome::Pending)
            && job.nodes.values().all(|n| n.finalized.is_some())
        {
            let mut receipt_nodes = Vec::with_capacity(job.nodes.len());
            for pn in job.nodes.values() {
                let Some(fin) = &pn.finalized else {
                    continue;
                };
                if fin.complete_sha256.len() != 64 {
                    job.outcome = CoordinatorJobOutcome::Failed(format!(
                        "invalid complete_sha256 from node-{}",
                        pn.node_id
                    ));
                    break;
                }
                receipt_nodes.push(ReceiptNodeV2 {
                    node_id: pn.node_id,
                    snapshot_dir: fin.snapshot_dir.clone(),
                    generation: pn.generation,
                    cut_point_sha256: pn.cut_point_sha256.clone(),
                    owner: BackupCleanupNodeOwner {
                        node_id: pn.node_id,
                        nonce: pn.nonce.clone(),
                    },
                    complete_sha256: fin.complete_sha256.clone(),
                    files: fin.files,
                    bytes: fin.bytes,
                    tablet_table_sha256: fin.tablet_table_sha256.clone(),
                    has_cluster_meta: pn.has_cluster_meta,
                    cluster_meta_sha256: pn.cluster_meta_sha256.clone(),
                });
            }
            if matches!(job.outcome, CoordinatorJobOutcome::Pending) {
                let receipt = CutReceiptV2 {
                    format: V2_RECEIPT_FORMAT.to_owned(),
                    cut_id: job.cut_id.clone(),
                    attempt: job.attempt.clone(),
                    cluster: job.cluster.clone(),
                    cluster_identity_sha256: job.cluster_identity_sha256.clone(),
                    source_ca_sha256: job.source_ca_sha256.clone(),
                    source_leaf_spki_sha256_by_node: job.source_leaf_spki_sha256_by_node.clone(),
                    rf: job.rf,
                    cut_point: job.cut_point.clone(),
                    cut_point_sha256: job.cut_point_sha256.clone(),
                    leader_node_id: job.leader_node_id,
                    leader_term: job.leader_term,
                    t_observed_ms: job.t_observed_ms,
                    unfrozen_at_ms: job.unfrozen_at_ms,
                    completed_at_ms: now_unix_ms(),
                    freeze_ms: job.freeze_ms,
                    check_passed: true,
                    expected_tablets_sha256: job.expected_tablets_sha256.clone(),
                    nodes: receipt_nodes,
                };
                tracing::info!(
                    cut_id = %receipt.cut_id,
                    attempt = %receipt.attempt,
                    nodes = receipt.nodes.len(),
                    freeze_ms = receipt.freeze_ms,
                    "completed V2 online consistent backup cut"
                );
                job.outcome = CoordinatorJobOutcome::Complete(Box::new(receipt));
            }
            job.observation.observe(&job.outcome);
        }

        match &job.outcome {
            CoordinatorJobOutcome::Complete(receipt) => Ok(serde_json::json!({
                "state": "complete",
                "cut_id": receipt.cut_id,
                "attempt": receipt.attempt,
                "receipt": receipt,
            })),
            CoordinatorJobOutcome::Failed(err) => Ok(serde_json::json!({
                "state": "failed",
                "cut_id": job.cut_id,
                "attempt": job.attempt,
                "error": err,
            })),
            CoordinatorJobOutcome::Pending => {
                let completed_nodes = job.nodes.values().filter(|n| n.finalized.is_some()).count();
                Ok(serde_json::json!({
                    "state": "pending",
                    "cut_id": job.cut_id,
                    "attempt": job.attempt,
                    "leader_node_id": job.leader_node_id,
                    "completed_nodes": completed_nodes,
                    "total_nodes": job.nodes.len(),
                }))
            }
        }
    }

    /// Cleans up temporary V2 per-node snapshots strictly for the exact `(node_id, nonce)` list
    /// recorded in the V2 receipt (`POST /api/v1/cluster/backup/v2/cleanup`). Never substitutes
    /// current cluster membership and reports any failed/unreachable node IDs explicitly.
    pub(crate) fn cleanup_online_backup_v2(
        &self,
        cut_id: String,
        attempt: String,
        nodes: Vec<BackupCleanupNodeOwner>,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        let Some(product) = &self.product else {
            return Err(ClusterHttpError::bad_data(
                "online backup requires multi-process product mode",
            ));
        };
        validate_cut_id(&cut_id).map_err(ClusterHttpError::bad_data)?;
        validate_hex_token("attempt", &attempt).map_err(ClusterHttpError::bad_data)?;
        if nodes.is_empty() {
            return Err(ClusterHttpError::bad_data(
                "backup V2 cleanup requires non-empty owner nodes list from receipt",
            ));
        }
        let mut seen = BTreeSet::new();
        for n in &nodes {
            if n.node_id == 0 || !seen.insert(n.node_id) {
                return Err(ClusterHttpError::bad_data(
                    "duplicate or invalid node_id in backup V2 cleanup request",
                ));
            }
            validate_hex_token("nonce", &n.nonce).map_err(ClusterHttpError::bad_data)?;
        }

        // Forward to a storage node if called on stateless gateway.
        if !self.nodes.contains_key(&NodeId(product.rpc.id)) {
            let leader = self.find_backup_leader()?;
            let req = BackupRpcRequest::CoordinateCleanupV2 {
                cut_id,
                attempt,
                nodes,
            };
            return match self.call_node_backup_rpc(leader, &req) {
                Ok(BackupRpcReply::CoordinatedV2(data)) => Ok(data),
                Ok(other) => Err(ClusterHttpError::internal(format!(
                    "unexpected V2 cleanup reply from leader node-{leader}: {other:?}"
                ))),
                Err(err) => Err(ClusterHttpError::unavailable(err)),
            };
        }

        let results: Vec<(u64, Result<BackupRpcReply, String>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = nodes
                .iter()
                .map(|n| {
                    let nid = n.node_id;
                    let req = BackupRpcRequest::CleanupV2 {
                        cut_id: cut_id.clone(),
                        attempt: attempt.clone(),
                        nonce: n.nonce.clone(),
                    };
                    scope.spawn(move || (nid, self.call_node_backup_rpc(nid, &req)))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| match h.join() {
                    Ok(v) => v,
                    Err(_) => (0, Err("CleanupV2 worker panicked".into())),
                })
                .collect()
        });

        let mut cleaned = Vec::new();
        let mut failed = Vec::new();
        for (nid, res) in results {
            match res {
                Ok(BackupRpcReply::CleanedV2 { removed }) => {
                    cleaned.push(serde_json::json!({ "node_id": nid, "removed": removed }));
                }
                Ok(other) => {
                    failed.push(serde_json::json!({
                        "node_id": nid,
                        "error": format!("unexpected reply: {other:?}")
                    }));
                }
                Err(err) => {
                    failed.push(serde_json::json!({ "node_id": nid, "error": err }));
                }
            }
        }
        if !failed.is_empty() {
            return Err(ClusterHttpError::unavailable(format!(
                "backup V2 cleanup failed on {} node(s): {}",
                failed.len(),
                serde_json::Value::Array(failed)
            )));
        }
        Ok(serde_json::json!({
            "cut_id": cut_id,
            "attempt": attempt,
            "nodes": cleaned,
        }))
    }

    fn abort_reserved_nodes_v2(
        &self,
        cut_id: &str,
        attempt: &str,
        reserved: &BTreeMap<u64, (u64, String)>,
        nonces: &BTreeMap<u64, String>,
        cleanup: &CutCleanup,
    ) {
        if cleanup.started.get().is_none() {
            cleanup.started.set(Some(Instant::now()));
        }
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(reserved.len());
            for &nid in reserved.keys() {
                if let Some(nonce) = nonces.get(&nid) {
                    let req = BackupRpcRequest::AbortV2 {
                        cut_id: cut_id.to_owned(),
                        attempt: attempt.to_owned(),
                        nonce: nonce.clone(),
                    };
                    handles.push((
                        nid,
                        scope.spawn(move || {
                            matches!(
                                self.call_node_backup_rpc(nid, &req),
                                Ok(BackupRpcReply::AbortedV2 { .. })
                            )
                        }),
                    ));
                }
            }
            for (nid, h) in handles {
                if !matches!(h.join(), Ok(true)) && cleanup.abort_failed.get().is_none() {
                    cleanup.abort_failed.set(Some(nid));
                }
            }
        });
    }
}

fn poll_finalization_v2(
    wait_ms: Option<u64>,
    call: Option<&peer_rpc::AdminCall>,
    mut poll: impl FnMut() -> Result<serde_json::Value, ClusterHttpError>,
) -> Result<serde_json::Value, ClusterHttpError> {
    let deadline = Instant::now() + Duration::from_millis(wait_ms.unwrap_or(10_000).min(25_000));
    loop {
        // The job is already registered and finalization runs independently.
        if call.is_some_and(peer_rpc::AdminCall::expired) {
            return Err(ClusterHttpError::unavailable("peer RPC deadline exceeded"));
        }
        let status = poll()?;
        // If the optional wait cannot fit in RPC 37, return the observed
        // state and its attempt while the caller can still poll the same job.
        if status["state"].as_str() != Some("pending")
            || Instant::now() >= deadline
            || call.is_some_and(|c| deadline >= c.deadline)
        {
            return Ok(status);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn validate_captured_tablets_v2(
    expected_tablets: &[BackupExpectedTablet],
    rf: u8,
    captured_by_node: &BTreeMap<u64, NodeCapturedSummaryV2>,
    failure: &mut CutFailure,
) -> Result<(), String> {
    let mut observed_primaries: BTreeMap<(u32, u64), (u64, &BackupTabletReceiptV2)> =
        BTreeMap::new();
    let mut observed_secondaries: BTreeMap<(u32, u64), (u64, &BackupTabletReceiptV2)> =
        BTreeMap::new();
    for (&nid, cap) in captured_by_node {
        for t in &cap.tablets {
            match t.role.as_str() {
                "primary" => {
                    if t.epoch != t.fenced_epoch
                        || t.durable_seq != t.committed_seq
                        || t.checkpoint_cut_seq > t.committed_seq
                    {
                        *failure = CutFailure::node("inconsistent_primary", nid);
                        return Err(format!(
                            "inconsistent captured primary tablet {} on node-{nid}",
                            t.tablet_id
                        ));
                    }
                    if observed_primaries
                        .insert((t.scope_group, t.tablet_id), (nid, t))
                        .is_some()
                    {
                        return Err(format!(
                            "duplicate captured primary for tablet {}",
                            t.tablet_id
                        ));
                    }
                }
                "secondary" => {
                    if t.epoch != t.fenced_epoch
                        || t.durable_seq != t.committed_seq
                        || t.checkpoint_cut_seq > t.committed_seq
                    {
                        *failure = CutFailure::node("inconsistent_secondary", nid);
                        return Err(format!(
                            "inconsistent captured secondary tablet {} on node-{nid}",
                            t.tablet_id
                        ));
                    }
                    if observed_secondaries
                        .insert((t.scope_group, t.tablet_id), (nid, t))
                        .is_some()
                    {
                        return Err(format!(
                            "duplicate captured secondary for tablet {}",
                            t.tablet_id
                        ));
                    }
                }
                "fenced_isolate" => {}
                other => {
                    *failure = CutFailure::node("invalid_role", nid);
                    return Err(format!(
                        "unexpected active tablet role '{other}' for tablet {} on node-{nid}",
                        t.tablet_id
                    ));
                }
            }
        }
    }
    if observed_primaries.len() != expected_tablets.len() {
        return Err(format!(
            "captured primary count ({}) != expected tablet count ({})",
            observed_primaries.len(),
            expected_tablets.len()
        ));
    }
    let expected_sec_count = if rf == 1 { 0 } else { expected_tablets.len() };
    if observed_secondaries.len() != expected_sec_count {
        return Err(format!(
            "captured secondary count ({}) != expected secondary count ({expected_sec_count})",
            observed_secondaries.len()
        ));
    }
    for exp in expected_tablets {
        let key = (exp.scope_group, exp.tablet_id);
        let Some(&(p_node, p)) = observed_primaries.get(&key) else {
            return Err(format!(
                "missing captured primary for tablet {}",
                exp.tablet_id
            ));
        };
        if p_node != exp.primary || p.epoch != exp.epoch || p.committed_seq < exp.committed_seq {
            *failure = CutFailure::node("primary_mismatch", p_node);
            return Err(format!(
                "captured primary mismatch for tablet {}: got node={p_node} epoch={} seq={}",
                exp.tablet_id, p.epoch, p.committed_seq
            ));
        }
        if let Some(exp_sec) = exp.secondary {
            let Some(&(s_node, s)) = observed_secondaries.get(&key) else {
                return Err(format!(
                    "missing captured secondary for RF=2 tablet {}",
                    exp.tablet_id
                ));
            };
            if s_node != exp_sec || s.epoch != p.epoch || s.committed_seq != p.committed_seq {
                return Err(format!(
                    "RF=2 captured skew for tablet {}: primary=(node={p_node},epoch={},seq={}) secondary=(node={s_node},epoch={},seq={})",
                    exp.tablet_id, p.epoch, p.committed_seq, s.epoch, s.committed_seq
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rpc37_cut_returns_the_observed_job_when_inline_wait_exceeds_the_stream() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1, addr), (2, addr)])));
        let scheduler = StorageScheduler::new(1);
        let server = tokio::spawn(client.with_id(2).serve(listener, move |_, method, body| {
            let scheduler = Arc::clone(&scheduler);
            async move {
                assert_eq!(method, peer_rpc::BACKUP_SNAPSHOT);
                scheduler
                    .run_backup(move || {
                        let BackupRpcRequest::CoordinateCutV2 { cut_id, wait_ms } =
                            crate::control_plane::socket::parse(&body)?
                        else {
                            return Err("expected a V2 cut".to_owned());
                        };
                        let mut first = Some(serde_json::json!({
                            "state": "pending", "cut_id": cut_id, "attempt": "ab".repeat(16),
                        }));
                        let status = poll_finalization_v2(wait_ms, body.admin.as_deref(), || {
                            first.take().ok_or_else(|| {
                                ClusterHttpError::internal("polled again on the backup worker")
                            })
                        })
                        .map_err(|err| err.message)?;
                        peer_rpc::reply(Ok(BackupRpcReply::CoordinatedV2(status)))
                            .map_err(|e| e.to_string())
                    })
                    .await?
            }
        }));
        let req = BackupRpcRequest::CoordinateCutV2 {
            cut_id: Some("forwarded-cut".to_owned()),
            wait_ms: Some(5_000),
        };
        let response: BackupRpcReply =
            tokio::task::spawn_blocking(move || client.call(2, peer_rpc::BACKUP_SNAPSHOT, &req))
                .await
                .unwrap()
                .unwrap();
        server.abort();
        let BackupRpcReply::CoordinatedV2(status) = response else {
            panic!("expected coordinator status");
        };
        assert_eq!(status["state"], "pending");
        assert_eq!(status["cut_id"], "forwarded-cut");
        assert_eq!(status["attempt"], "ab".repeat(16));
        assert!(status.get("receipt").is_none());
    }

    #[test]
    fn inline_cut_wait_preserves_immediate_failure_and_poll_errors() {
        let cancel = peer_rpc::StreamCancel::new();
        let call = peer_rpc::AdminCall::new(1, Instant::now(), Arc::clone(&cancel));
        let failed = serde_json::json!({"state": "failed", "attempt": "ab".repeat(16)});
        assert_eq!(
            poll_finalization_v2(None, Some(&call), || Ok(failed.clone())).unwrap(),
            failed
        );
        let err = poll_finalization_v2(None, Some(&call), || {
            Err(ClusterHttpError::unavailable("finalize status unavailable"))
        })
        .unwrap_err();
        assert_eq!(err.status_code, 503);
        cancel.trigger();
        let err = poll_finalization_v2(None, Some(&call), || {
            panic!("an abandoned stream must not dispatch a status round")
        })
        .unwrap_err();
        assert_eq!(err.status_code, 503);
    }

    #[test]
    fn sharded_hints_handle_4096_tablets_with_u64_max_below_rpc37_frame_limit() {
        let hints: Vec<(u64, u64, u64)> = (1..=4096u64)
            .map(|tid| (tid, u64::MAX - tid, u64::MAX - tid * 7))
            .collect();
        let attempt = random_hex_128();
        let nonce = random_hex_128();
        let (digest, chunks) =
            build_sharded_hints_chunks("large-topo-4096", &attempt, &nonce, 1, &hints);
        let count = chunks.len();
        assert_eq!(count, 4096 / MAX_HINTS_PER_CHUNK);

        let mut asm = ShardedHintsAssembler::new(count as u32, digest).unwrap();
        for (i, chunk) in chunks.enumerate() {
            let req = chunk.expect("4096-tablet hints must shard cleanly below 64 KiB");
            let wire_len = serde_json::to_vec(&req).unwrap().len();
            assert!(
                wire_len < peer_rpc::BACKUP_SNAPSHOT_MAX_REQUEST_BYTES,
                "chunk {i} wire_len={wire_len} must stay strictly below 64 KiB"
            );
            let BackupRpcRequest::HintsChunkV2 {
                chunk_index,
                total_chunks,
                hints_sha256,
                hints: part,
                ..
            } = req
            else {
                panic!("expected HintsChunkV2");
            };
            assert_eq!(chunk_index as usize, i);
            assert_eq!(total_chunks as usize, count);
            let (_, done) = asm
                .ingest_chunk(chunk_index, total_chunks, &hints_sha256, part)
                .unwrap();
            assert_eq!(done, i + 1 == count);
        }
        assert_eq!(asm.assembled.as_deref(), Some(hints.as_slice()));

        // Tampered digest fails closed.
        let mut bad_asm = ShardedHintsAssembler::new(1, "0".repeat(64)).unwrap();
        assert!(bad_asm
            .ingest_chunk(0, 1, &"0".repeat(64), vec![(1, 1, 1)])
            .is_err());
    }

    #[test]
    fn owned_v2_dir_cleanup_enforces_owner_nonce_complete_guard_and_symlink_safety() {
        let tmp = tempfile::tempdir().unwrap();
        let cluster_dir = tmp.path();
        let v2_root = cluster_dir.join(BACKUPS_V2_DIR_NAME);
        let snap_dir = v2_root.join("nightly-01");
        ensure_private_dir_no_symlink(&v2_root).unwrap();
        let snap_meta = create_private_dir_strict(&snap_dir).unwrap();
        let ino = dir_inode(&snap_meta);
        let attempt = random_hex_128();
        let nonce = random_hex_128();
        let owner = BackupOwnerFile {
            format: V2_OWNER_FORMAT.into(),
            cut_id: "nightly-01".into(),
            attempt: attempt.clone(),
            node_id: 1,
            nonce: nonce.clone(),
            coordinator_node_id: 1,
            created_at_ms: 1_000,
        };
        write_private_file_new(
            &snap_dir.join(OWNER_FILE_NAME),
            &serde_json::to_vec(&owner).unwrap(),
        )
        .unwrap();

        // Wrong nonce or wrong attempt MUST be rejected without deleting the directory.
        let wrong_nonce = random_hex_128();
        assert!(remove_owned_v2_dir(
            cluster_dir,
            "nightly-01",
            &attempt,
            1,
            &wrong_nonce,
            Some(ino),
            false
        )
        .is_err());
        assert!(snap_dir.is_dir());

        // Abort (forbid_complete = true) refuses to delete once complete.json exists.
        write_private_file_new(&snap_dir.join(COMPLETE_FILE_NAME), b"{}").unwrap();
        assert!(remove_owned_v2_dir(
            cluster_dir,
            "nightly-01",
            &attempt,
            1,
            &nonce,
            Some(ino),
            true
        )
        .is_err());
        assert!(snap_dir.is_dir());

        // Explicit CleanupV2 (forbid_complete = false) with matching owner + inode succeeds via .trash.
        assert!(remove_owned_v2_dir(
            cluster_dir,
            "nightly-01",
            &attempt,
            1,
            &nonce,
            Some(ino),
            false
        )
        .unwrap());
        assert!(!snap_dir.exists());

        // Symlink in backups-v2/<cut_id> is refused without following.
        #[cfg(unix)]
        {
            let victim = cluster_dir.join("victim");
            std::fs::create_dir(&victim).unwrap();
            std::os::unix::fs::symlink(&victim, v2_root.join("sym-cut")).unwrap();
            assert!(
                remove_owned_v2_dir(cluster_dir, "sym-cut", &attempt, 1, &nonce, None, false)
                    .is_err()
            );
            assert!(victim.is_dir());
        }
    }

    #[test]
    fn finalize_node_snapshot_publishes_complete_json_outside_payload_without_self_hash() {
        let tmp = tempfile::tempdir().unwrap();
        let snap_dir = tmp.path().join("cut-fin");
        let payload = snap_dir.join(PAYLOAD_DIR_NAME);
        create_private_dir_strict(&snap_dir).unwrap();
        create_private_dir_strict(&payload).unwrap();
        write_private_file_new(&payload.join("raft-state.json"), b"{\"ok\":true}").unwrap();
        write_private_file_new(&payload.join("tablet-enrolled"), b"hourwing-tablet-v1\n").unwrap();

        let cut_point = BackupCutPointK {
            cluster_identity_digest: "a".repeat(64),
            cluster_version: 1,
            catalog_version: 2,
            barrier_log_id: BackupCutLogId {
                term: 1,
                node_id: 1,
                index: 5,
            },
            membership_log_id: Some(BackupCutLogId {
                term: 1,
                node_id: 1,
                index: 1,
            }),
            membership_digest: "b".repeat(64),
            catalog_digest: "c".repeat(64),
            active_node_ids: vec![1, 2, 3],
            topology_digest: "d".repeat(64),
        };
        let captured = CapturedPayloadSpec {
            cut_point_sha256: cut_point.digest_sha256(),
            cut_point,
            metadata_snapshot: crate::runtime::metadata::MetadataFreezeSnapshot {
                has_file: false,
                sha256: None,
                bytes: 0,
                scopes: 0,
            },
            tablets: vec![],
            expected_files: BTreeMap::from([
                ("raft-state.json".to_owned(), 11),
                ("tablet-enrolled".to_owned(), 19),
            ]),
        };
        let attempt = random_hex_128();
        let nonce = random_hex_128();
        let summary = finalize_node_snapshot_v2(
            &snap_dir,
            "cut-fin",
            &attempt,
            1,
            &nonce,
            1,
            &"e".repeat(64),
            &"f".repeat(64),
            &captured,
        )
        .expect("finalize succeeds");
        assert_eq!(summary.files, 2);
        assert_eq!(summary.bytes, 30);
        assert_eq!(summary.complete_sha256.len(), 64);

        let complete_raw = std::fs::read(snap_dir.join(COMPLETE_FILE_NAME)).unwrap();
        assert_eq!(
            crate::peer_tls::sha256_hex(&complete_raw),
            summary.complete_sha256
        );
        let parsed: NodeCompleteManifestV2 = serde_json::from_slice(&complete_raw).unwrap();
        assert_eq!(parsed.files.len(), 2);
        assert!(
            parsed.files.iter().all(|f| f.path != COMPLETE_FILE_NAME),
            "complete.json must sit outside payload and never self-hash"
        );
    }

    #[test]
    fn metadata_all_v2_peer_rpc_reply_roundtrips_multi_scope_empty_and_preserves_wire_json() {
        let rec = |kind: &str, help: &str, unit: &str| PersistedMetricRecord {
            kind: kind.to_owned(),
            help: help.to_owned(),
            unit: unit.to_owned(),
        };
        let mut by_scope: BTreeMap<u32, crate::runtime::metadata::Families> = BTreeMap::new();
        by_scope.insert(
            0,
            BTreeMap::from([(
                "default_gauge".to_owned(),
                vec![rec("gauge", "default scope help", "seconds")],
            )]),
        );
        by_scope.insert(
            2,
            BTreeMap::from([
                (
                    "reloc_restore_probe".to_owned(),
                    vec![
                        rec("gauge", "pre-remove probe", "1"),
                        rec("counter", "alt record", "bytes"),
                    ],
                ),
                (
                    "second_family".to_owned(),
                    vec![rec("histogram", "hist help", "")],
                ),
            ]),
        );
        // Numeric order places 2 before 10, unlike sorting string keys.
        by_scope.insert(
            10,
            BTreeMap::from([("ten".to_owned(), vec![rec("gauge", "ten", "")])]),
        );
        by_scope.insert(
            u32::MAX,
            BTreeMap::from([("max_scope_metric".to_owned(), vec![rec("gauge", "max", "")])]),
        );

        let reply = BackupRpcReply::MetadataAllV2 {
            by_scope: by_scope.clone(),
        };
        let wire = peer_rpc::reply(Ok(reply)).expect("encode MetadataAllV2 reply");

        // Compare bytes with the original unadapted writer. Going through a JSON
        // value would discard the original field and numeric scope ordering.
        #[derive(Serialize)]
        #[serde(tag = "kind", rename_all = "snake_case")]
        enum OriginalReply<'a> {
            MetadataAllV2 {
                by_scope: &'a BTreeMap<u32, crate::runtime::metadata::Families>,
            },
        }
        let expected_wire = peer_rpc::reply(Ok(OriginalReply::MetadataAllV2 {
            by_scope: &by_scope,
        }))
        .unwrap();
        assert_eq!(wire, expected_wire, "MetadataAllV2 wire bytes changed");
        let wire_text = std::str::from_utf8(&wire).unwrap();
        assert!(wire_text.contains("\"kind\":\"metadata_all_v2\""));
        assert!(wire_text.contains("\"0\":{"));
        assert!(wire_text.contains("\"2\":{"));
        assert!(wire_text.contains("\"4294967295\":{"));

        let decoded: BackupRpcReply =
            peer_rpc::decode_reply(&wire).expect("decode multi-scope MetadataAllV2 reply");
        let BackupRpcReply::MetadataAllV2 { by_scope: got } = decoded else {
            panic!("expected MetadataAllV2");
        };
        assert_eq!(
            serde_json::to_value(&got).unwrap(),
            serde_json::to_value(&by_scope).unwrap(),
            "decoded multi-scope Families must match original exactly"
        );

        // Empty map round-trips cleanly with identical wire shape.
        let empty_wire = peer_rpc::reply(Ok(BackupRpcReply::MetadataAllV2 {
            by_scope: BTreeMap::new(),
        }))
        .expect("encode empty MetadataAllV2 reply");
        assert_eq!(
            std::str::from_utf8(&empty_wire).unwrap(),
            r#"{"Ok":{"kind":"metadata_all_v2","by_scope":{}}}"#
        );
        let decoded_empty: BackupRpcReply =
            peer_rpc::decode_reply(&empty_wire).expect("decode empty MetadataAllV2 reply");
        let BackupRpcReply::MetadataAllV2 {
            by_scope: got_empty,
        } = decoded_empty
        else {
            panic!("expected MetadataAllV2");
        };
        assert!(got_empty.is_empty());
    }

    #[test]
    fn metadata_all_v2_peer_rpc_decode_rejects_invalid_overflow_alias_and_duplicate_scope_keys() {
        let valid_families = r#"{"m":[{"kind":"gauge","help":"h","unit":"1"}]}"#;
        let bad_payloads = [
            // Non-numeric / empty / whitespace / signed
            format!(r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"":{valid_families}}}}}}}"#),
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"abc":{valid_families}}}}}}}"#
            ),
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"+2":{valid_families}}}}}}}"#
            ),
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"-1":{valid_families}}}}}}}"#
            ),
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{" 2":{valid_families}}}}}}}"#
            ),
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"2 ":{valid_families}}}}}}}"#
            ),
            // Leading-zero aliases (must never alias "0" or "2")
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"00":{valid_families}}}}}}}"#
            ),
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"02":{valid_families}}}}}}}"#
            ),
            // u32::MAX + 1 overflow
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"4294967296":{valid_families}}}}}}}"#
            ),
            // Duplicate exact key (must not silently overwrite)
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"2":{valid_families},"2":{{"other":[{{"kind":"gauge","help":"h2","unit":"1"}}]}}}}}}}}"#
            ),
            // Duplicate via alias
            format!(
                r#"{{"Ok":{{"kind":"metadata_all_v2","by_scope":{{"2":{valid_families},"02":{valid_families}}}}}}}"#
            ),
            // Wrong JSON value type for by_scope
            r#"{"Ok":{"kind":"metadata_all_v2","by_scope":[]}}"#.to_owned(),
            r#"{"Ok":{"kind":"metadata_all_v2","by_scope":null}}"#.to_owned(),
        ];

        for raw in bad_payloads {
            serde_json::from_str::<serde_json::Value>(&raw).expect("valid JSON fixture");
            let Err(err) = peer_rpc::decode_reply::<BackupRpcReply>(raw.as_bytes()) else {
                panic!("malformed MetadataAllV2 payload must fail: {raw}");
            };
            assert!(
                !err.to_string().is_empty(),
                "expected non-empty error for {raw}"
            );
        }
    }
}

#[cfg(test)]
mod probe_compat;

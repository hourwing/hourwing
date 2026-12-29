// SPDX-License-Identifier: Apache-2.0
//! Capability-probe compatibility and release regressions for V2 online consistent
//! backup (`RPC 37`, `BACKUP_SNAPSHOT`) along the real production coordinator entry point
//! [`ClusterRuntime::start_online_backup_cut_v2`] over loopback mTLS [`PeerRpc`].
//!
//! Aligned with `HOURWING-PLAN.md` §2.1 (`v1.0`) and `docs/online-backup.md`:
//! - **Simulated capability mismatch (covered here)**: real 3-node loopback `ClusterRuntime` +
//!   `SocketControlPlane` + `BackupControlCallbacks` cluster where one follower's RPC 37
//!   handler simulates an unupgraded or capability-mismatched peer (pre-RPC-37
//!   `unknown peer RPC method`, legacy V1-only RPC 37 decoder rejecting `probe_capabilities_v2`,
//!   `protocol_version != 2`, mixed CA fingerprint, mismatched `node_id`, or unexpected reply),
//!   plus a healthy all-V2 normal control cut and legacy V1 inbound rejection on a V2 node.
//! - **Dual-binary / multi-host verification (separate)**: running two independently built
//!   Hourwing binaries across physical hosts during a rolling upgrade is verified separately in
//!   Stage 2 / `v1.0` compatibility validation and is not claimed by this loopback test suite.
//!
//! Scope stays distinct from legacy V1 bundle verification (`online.py verify`), opt-in backup
//! metrics (`tests/backup_metrics.rs`), and full backup/restore bundle assembly drills.

use super::*;
use crate::backup_inspect::inspect_backup_node_dir;
use crate::control_plane::disk_watermarks::LocalDiskState;
use crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS;
use crate::control_plane::socket::SocketControlPlane;
use crate::peer_rpc::{self, PeerBody, PeerRpc};
use crate::runtime::metadata::Families;
use crate::runtime::product::cardinality::{CardinalityConfig, PrimaryCardinality};
use crate::runtime::product::{BackupControlCallbacks, ProductRuntime, StorageScheduler};
use crate::runtime::{
    build_uniform_shared_specs, ClusterHttpError, ClusterRuntime, ClusterRuntimeConfig,
    PersistedMetricRecord, RoutedSampleItem, RoutedTabletWrite, SystemMonoClock, WriteProtocol,
};
use crate::types::{InitialTabletSpec, NodeRole};
use hourwing_faultfs::{Fs, RealFs};
use hourwing_promql::SampleValue;
use hourwing_remote::{encode_series, Sample as RemoteSample};
use hourwing_router::AuthPolicy;
use hourwing_tablet_contract::{
    CanonicalLabel, NodeId, ScopeId, SlotId, SubBatchId, TabletId, TabletSeq,
};
use parking_lot::{Mutex, RwLock};
use serde::Deserialize;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::AbortHandle;

const CLUSTER_NAME: &str = "backup-v2-probe-compat";
const TABLET_COUNT: u16 = 4;

type ObservedCut<T> = (T, Vec<serde_json::Value>);

// Install the subscriber on the actual coordinator or capture worker, never process-wide.
fn observe_cut<T>(run: impl FnOnce() -> T) -> ObservedCut<T> {
    use std::io::{BufRead, Seek};
    let mut log = tempfile::tempfile().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_max_level(tracing::Level::WARN)
        .with_writer(log.try_clone().unwrap())
        .finish();
    let result = tracing::subscriber::with_default(subscriber, run);
    log.rewind().unwrap();
    let warnings = std::io::BufReader::new(log)
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(&line.unwrap()).unwrap()["fields"].take()
        })
        .filter(|fields| {
            fields["message"] == "V2 backup cut failed"
                || fields["message"] == "V2 backup capture failed"
        })
        .collect();
    (result, warnings)
}

/// Strictly V1-only RPC 37 request decoder representing an older storage node that supports
/// legacy backup V1 phases but does not recognize `probe_capabilities_v2` or any V2 phase.
#[derive(Debug, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
#[allow(dead_code)]
enum LegacyV1BackupRpcRequest {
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RecordedBackupPhase {
    Prepare,
    FreezePrimary,
    CaptureSnapshot,
    UnfreezePrimary,
    CleanupSnapshot,
    ProbeCapabilitiesV2,
    ReserveV2,
    BarrierV2,
    FreezeV2,
    HintsChunkV2,
    CaptureV2,
    CheckV2,
    ReleaseV2,
    FinalizeV2,
    FinalizeStatusV2,
    AbortV2,
    CleanupV2,
    CoordinateCutV2,
    CoordinateStatusV2,
    CoordinateCleanupV2,
    MetadataFreezeV2,
    MetadataReadAllV2,
    MetadataControlledApplyV2,
    MetadataUnfreezeV2,
    Unparseable(String),
}

impl RecordedBackupPhase {
    fn from_wire(body: &[u8]) -> Self {
        match serde_json::from_slice::<BackupRpcRequest>(body) {
            Ok(BackupRpcRequest::Prepare) => Self::Prepare,
            Ok(BackupRpcRequest::FreezePrimary { .. }) => Self::FreezePrimary,
            Ok(BackupRpcRequest::CaptureSnapshot { .. }) => Self::CaptureSnapshot,
            Ok(BackupRpcRequest::UnfreezePrimary { .. }) => Self::UnfreezePrimary,
            Ok(BackupRpcRequest::CleanupSnapshot { .. }) => Self::CleanupSnapshot,
            Ok(BackupRpcRequest::ProbeCapabilitiesV2) => Self::ProbeCapabilitiesV2,
            Ok(BackupRpcRequest::ReserveV2 { .. }) => Self::ReserveV2,
            Ok(BackupRpcRequest::BarrierV2 { .. }) => Self::BarrierV2,
            Ok(BackupRpcRequest::FreezeV2 { .. }) => Self::FreezeV2,
            Ok(BackupRpcRequest::HintsChunkV2 { .. }) => Self::HintsChunkV2,
            Ok(BackupRpcRequest::CaptureV2 { .. }) => Self::CaptureV2,
            Ok(BackupRpcRequest::CheckV2 { .. }) => Self::CheckV2,
            Ok(BackupRpcRequest::ReleaseV2 { .. }) => Self::ReleaseV2,
            Ok(BackupRpcRequest::FinalizeV2 { .. }) => Self::FinalizeV2,
            Ok(BackupRpcRequest::FinalizeStatusV2 { .. }) => Self::FinalizeStatusV2,
            Ok(BackupRpcRequest::AbortV2 { .. }) => Self::AbortV2,
            Ok(BackupRpcRequest::CleanupV2 { .. }) => Self::CleanupV2,
            Ok(BackupRpcRequest::CoordinateCutV2 { .. }) => Self::CoordinateCutV2,
            Ok(BackupRpcRequest::CoordinateStatusV2 { .. }) => Self::CoordinateStatusV2,
            Ok(BackupRpcRequest::CoordinateCleanupV2 { .. }) => Self::CoordinateCleanupV2,
            Ok(BackupRpcRequest::MetadataFreezeV2 { .. }) => Self::MetadataFreezeV2,
            Ok(BackupRpcRequest::MetadataReadAllV2 { .. }) => Self::MetadataReadAllV2,
            Ok(BackupRpcRequest::MetadataControlledApplyV2 { .. }) => {
                Self::MetadataControlledApplyV2
            }
            Ok(BackupRpcRequest::MetadataUnfreezeV2 { .. }) => Self::MetadataUnfreezeV2,
            Err(err) => Self::Unparseable(err.to_string()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedBackupRpc {
    sender: u64,
    phase: RecordedBackupPhase,
}

#[derive(Clone)]
enum BackupPeerMode {
    /// Upgraded V2 storage node executing `ClusterRuntime::handle_backup_snapshot_rpc`.
    HealthyV2,
    ObserveCapture {
        fault: Option<CaptureFault>,
        finished: std::sync::mpsc::Sender<ObservedCut<Vec<u8>>>,
    },
    CancelCut(Arc<CancelCut>),
    HoldHints {
        both_assembled: Arc<tokio::sync::Barrier>,
        refuse: bool,
    },
    /// Reject only the named phases, exercising the real handler for every other phase.
    RefusePhases {
        phases: Vec<RecordedBackupPhase>,
        leader: Arc<BarrierCounters>,
        releases_at_abort: Arc<AtomicUsize>,
    },
    /// Pre-RPC-37 storage node returning `unknown peer RPC method` on RPC 37.
    LegacyPreRpc37,
    /// Legacy V1-only RPC 37 storage node whose decoder rejects `probe_capabilities_v2`.
    LegacyV1Rpc37,
    /// Peer answering `ProbeCapabilitiesV2` with a non-V2 `protocol_version`.
    ProtocolVersionMismatch(u16),
    /// Peer answering `ProbeCapabilitiesV2` with a foreign `ca_sha256`.
    MixedCa(String),
    /// Peer answering `ProbeCapabilitiesV2` with a mismatched `node_id`.
    WrongNodeId(u64),
    /// Peer answering `ProbeCapabilitiesV2` with a non-`CapabilitiesV2` reply variant.
    UnexpectedProbeReply,
}

#[derive(Clone)]
enum CaptureFault {
    UnfreezeMetadataAtPool,
    ExistingStore,
    ExistingFile(&'static str),
    RaftImage(Result<Vec<u8>, String>),
}

fn observe_peer_capture(
    runtime: &ClusterRuntime,
    peer: u64,
    body: &PeerBody,
    fault: Option<CaptureFault>,
    finished: std::sync::mpsc::Sender<ObservedCut<Vec<u8>>>,
) -> Result<Vec<u8>, String> {
    let BackupRpcRequest::CaptureV2 {
        cut_id, attempt, ..
    } = crate::control_plane::socket::parse(body)?
    else {
        return runtime.handle_backup_snapshot_rpc(peer, body);
    };
    let product = runtime.product().unwrap();
    let payload = runtime
        .config
        .cluster_dir
        .join(BACKUPS_V2_DIR_NAME)
        .join(&cut_id)
        .join(PAYLOAD_DIR_NAME);
    let store = payload.join(format!("node-{}", product.rpc.id));
    let capture = || observe_cut(|| runtime.handle_backup_snapshot_rpc(peer, body));
    let (reply, warnings) = match fault {
        Some(CaptureFault::UnfreezeMetadataAtPool) => std::thread::scope(|scope| {
            // Wait until the receiver has passed both initial checks, then release
            // just the metadata freeze while it is blocked acquiring exclusive_pool.
            let node = runtime.product_node().unwrap().1;
            let stream = body.admin.as_deref().unwrap();
            let gate = node.wal_gate.read();
            let worker = scope.spawn(capture);
            while node.exclusive_waiting.load(Ordering::Acquire) == 0 {
                assert!(!worker.is_finished() && !stream.expired());
                std::thread::yield_now();
            }
            assert!(runtime.unfreeze_local_metadata(&attempt));
            drop(gate);
            let result = worker.join().unwrap();
            assert!(std::fs::read_dir(&payload).unwrap().next().is_none());
            result
        }),
        Some(CaptureFault::ExistingStore) => {
            std::fs::create_dir(&store).unwrap();
            capture()
        }
        Some(CaptureFault::ExistingFile(name)) => {
            let conflict = payload.join(name);
            std::fs::write(&conflict, b"existing").unwrap();
            let result = capture();
            assert!(std::fs::read_dir(&store).unwrap().next().is_some());
            assert!(payload.join("tablet-enrolled").is_file());
            assert_eq!(std::fs::read(conflict).unwrap(), b"existing");
            result
        }
        Some(CaptureFault::RaftImage(ref image)) => {
            let result = capture();
            let archived = payload.join("raft-state.json");
            match image {
                Ok(bytes) => assert_eq!(&std::fs::read(archived).unwrap(), bytes),
                Err(_) => assert!(!archived.exists()),
            }
            result
        }
        None => capture(),
    };
    // Check while CheckV2/AbortV2 cannot have consumed or removed the evidence.
    {
        let v2 = product.backup_v2.lock();
        let session = &v2.node_sessions[&(cut_id, attempt)];
        assert_eq!(session.captured.is_some(), fault.is_none());
        assert!(!session.checked);
    }
    let reply = reply?;
    finished.send((reply.clone(), warnings)).unwrap();
    Ok(reply)
}

// Hold one successful follower reply until the leader sees the real gateway
// CANCEL frame. Capture the worker's result because the stream has gone away.
struct CancelCut {
    after: RecordedBackupPhase,
    cancel: AtomicBool,
    stream: Mutex<Option<peer_rpc::AdminCall>>,
    finished: std::sync::mpsc::Sender<ObservedCut<Result<Vec<u8>, String>>>,
}

impl CancelCut {
    fn handle(
        &self,
        runtime: &ClusterRuntime,
        peer: u64,
        phase: RecordedBackupPhase,
        body: &PeerBody,
    ) -> Result<Vec<u8>, String> {
        if phase == RecordedBackupPhase::CoordinateCutV2 {
            *self.stream.lock() = body.admin.as_deref().cloned();
            let (result, warnings) = observe_cut(|| runtime.handle_backup_snapshot_rpc(peer, body));
            let _ = self.finished.send((result.clone(), warnings));
            return result;
        }
        let result = runtime.handle_backup_snapshot_rpc(peer, body);
        if phase == self.after {
            let stream = self.stream.lock().clone().expect("gateway RPC 37 stream");
            self.cancel.store(true, Ordering::Release);
            while !stream.expired() {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(
                Instant::now() < stream.deadline,
                "gateway CANCEL was not delivered"
            );
        }
        result
    }
}

#[derive(Debug, Default)]
struct BarrierCounters {
    begin_barrier: AtomicUsize,
    verify_barrier: AtomicUsize,
    release_barrier: AtomicUsize,
    wait_applied_log: AtomicUsize,
    local_inspection: AtomicUsize,
    raft_image_digests: Mutex<Vec<String>>,
}

impl BarrierCounters {
    fn reset(&self) {
        self.begin_barrier.store(0, Ordering::SeqCst);
        self.verify_barrier.store(0, Ordering::SeqCst);
        self.release_barrier.store(0, Ordering::SeqCst);
        self.wait_applied_log.store(0, Ordering::SeqCst);
        self.local_inspection.store(0, Ordering::SeqCst);
        self.raft_image_digests.lock().clear();
    }

    fn snapshot(&self) -> (usize, usize, usize, usize, usize) {
        (
            self.begin_barrier.load(Ordering::SeqCst),
            self.verify_barrier.load(Ordering::SeqCst),
            self.release_barrier.load(Ordering::SeqCst),
            self.wait_applied_log.load(Ordering::SeqCst),
            self.local_inspection.load(Ordering::SeqCst),
        )
    }
}

struct NodeHarness {
    id: u64,
    dir: PathBuf,
    rpc: PeerRpc,
    control: Arc<SocketControlPlane>,
    runtime: Arc<ClusterRuntime>,
    counters: Arc<BarrierCounters>,
}

struct LoopbackBackupCluster {
    _temp: TempDir,
    nodes: BTreeMap<u64, NodeHarness>,
    specs: Vec<InitialTabletSpec>,
    genesis_peers: BTreeMap<u64, String>,
    leader_id: u64,
    healthy_follower_id: u64,
    compat_peer_id: u64,
    backup_modes: Arc<Mutex<BTreeMap<u64, BackupPeerMode>>>,
    rpc_log: Arc<Mutex<BTreeMap<u64, Vec<RecordedBackupRpc>>>>,
    tasks: Vec<AbortHandle>,
    next_write_seq: u64,
}

impl Drop for LoopbackBackupCluster {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        for node in self.nodes.values() {
            let _ = node.runtime.close();
        }
    }
}

impl LoopbackBackupCluster {
    async fn start() -> Self {
        let temp = TempDir::new().expect("create tempdir for loopback backup cluster");
        let mut listeners = Vec::with_capacity(3);
        let mut peer_addrs: BTreeMap<u64, SocketAddr> = BTreeMap::new();
        for node_id in 1..=3u64 {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback peer listener");
            peer_addrs.insert(node_id, listener.local_addr().expect("peer local_addr"));
            listeners.push((node_id, listener));
        }

        let genesis_peers: BTreeMap<u64, String> = peer_addrs
            .iter()
            .map(|(&id, addr)| (id, addr.to_string()))
            .collect();
        let peers = Arc::new(peer_addrs);
        let specs = build_uniform_shared_specs(3, TABLET_COUNT).expect("uniform RF=2 specs");
        let backup_modes: Arc<Mutex<BTreeMap<u64, BackupPeerMode>>> = Arc::new(Mutex::new(
            (1..=3u64)
                .map(|id| (id, BackupPeerMode::HealthyV2))
                .collect(),
        ));
        let rpc_log: Arc<Mutex<BTreeMap<u64, Vec<RecordedBackupRpc>>>> =
            Arc::new(Mutex::new(BTreeMap::new()));

        let mut nodes = BTreeMap::new();
        let mut tasks = Vec::new();

        for (node_id, listener) in listeners {
            let dir = temp.path().join(format!("node-{node_id}"));
            std::fs::create_dir_all(&dir).expect("create node cluster dir");
            std::fs::write(dir.join("tablet-enrolled"), b"hourwing-tablet-v1\n")
                .expect("write tablet-enrolled");
            std::fs::write(
                dir.join("tablet-identity.json"),
                serde_json::to_vec(&json!({
                    "format": 1,
                    "node": node_id,
                    "manifest": {
                        "cluster": CLUSTER_NAME,
                        "peers": genesis_peers,
                        "tablets": TABLET_COUNT,
                    },
                }))
                .expect("serialize tablet-identity.json"),
            )
            .expect("write tablet-identity.json");

            let lock = RealFs::default()
                .lock_exclusive(&dir.join("tablet-process.lock"))
                .expect("acquire node process lock");
            let rpc = PeerRpc::for_test(node_id, Arc::clone(&peers));
            let clock = Arc::new(SystemMonoClock::new());
            let local_disk = LocalDiskState::new(dir.clone(), Default::default());
            let control = SocketControlPlane::open(
                rpc.clone(),
                clock.clone(),
                dir.join("raft-state.json"),
                false,
                BTreeMap::new(),
                DEFAULT_DEAD_NODE_DELAY_NS,
                local_disk.clone(),
            )
            .expect("open SocketControlPlane");

            let counters = Arc::new(BarrierCounters::default());
            let backup_control = Arc::new(BackupControlCallbacks {
                begin_barrier: {
                    let control = Arc::clone(&control);
                    let counters = Arc::clone(&counters);
                    Box::new(move |owner, lease| {
                        counters.begin_barrier.fetch_add(1, Ordering::SeqCst);
                        control.begin_backup_barrier(owner, lease)
                    })
                },
                verify_barrier: {
                    let control = Arc::clone(&control);
                    let counters = Arc::clone(&counters);
                    Box::new(move |owner, term, l| {
                        counters.verify_barrier.fetch_add(1, Ordering::SeqCst);
                        control.verify_backup_barrier(owner, term, l)
                    })
                },
                release_barrier: {
                    let control = Arc::clone(&control);
                    let counters = Arc::clone(&counters);
                    Box::new(move |owner| {
                        counters.release_barrier.fetch_add(1, Ordering::SeqCst);
                        control.release_backup_barrier(owner)
                    })
                },
                wait_applied_log: {
                    let control = Arc::clone(&control);
                    let counters = Arc::clone(&counters);
                    Box::new(move |target, deadline| {
                        counters.wait_applied_log.fetch_add(1, Ordering::SeqCst);
                        control.wait_applied_log(target, deadline)
                    })
                },
                local_inspection: {
                    let control = Arc::clone(&control);
                    let counters = Arc::clone(&counters);
                    Box::new(move |cluster_name, tablets, genesis_peers| {
                        counters.local_inspection.fetch_add(1, Ordering::SeqCst);
                        control.local_backup_inspection(cluster_name, tablets, genesis_peers)
                    })
                },
                durable_raft_image: {
                    let control = Arc::clone(&control);
                    let counters = Arc::clone(&counters);
                    let backup_modes = Arc::clone(&backup_modes);
                    Box::new(move || {
                        if let Some(BackupPeerMode::ObserveCapture {
                            fault: Some(CaptureFault::RaftImage(image)),
                            ..
                        }) = backup_modes.lock().get(&node_id)
                        {
                            return image.clone();
                        }
                        let image = control.durable_raft_image_for_backup()?;
                        counters
                            .raft_image_digests
                            .lock()
                            .push(crate::peer_tls::sha256_hex(&image));
                        Ok(image)
                    })
                },
                current_leader: {
                    let control = Arc::clone(&control);
                    Box::new(move || control.current_leader())
                },
            });

            let mut cfg = ClusterRuntimeConfig::new(dir.clone());
            cfg.node_count = 3;
            cfg.tablet_count = TABLET_COUNT;
            cfg.auth_policy = AuthPolicy::relaxed();
            cfg.allow_anonymous = true;
            let cardinality =
                PrimaryCardinality::new(cfg.quota_limits, CardinalityConfig::default(), None);
            let control_for_draining = Arc::clone(&control);
            let control_for_admin = Arc::clone(&control);
            let control_for_status = Arc::clone(&control);
            let runtime = ClusterRuntime::open_product(
                cfg,
                NodeRole::All,
                control.clone(),
                clock,
                ProductRuntime {
                    cluster_name: CLUSTER_NAME.to_owned(),
                    rpc: rpc.clone(),
                    generation: format!("probe-compat-node-{node_id}"),
                    writes: Default::default(),
                    fanout: Default::default(),
                    scheduler: StorageScheduler::new(4),
                    cardinality: RwLock::new(cardinality),
                    governance_snapshot_cache: Mutex::default(),
                    local_429_cache: Mutex::default(),
                    quota_explain: Default::default(),
                    maintenance: Mutex::default(),
                    maintenance_backlog: Default::default(),
                    maintenance_gate: Default::default(),
                    repair: Default::default(),
                    backup_op_lock: Mutex::new(()),
                    backup_v2: Mutex::default(),
                    backup_control: Some(backup_control),
                    local_disk: Some(local_disk),
                    local_draining: Some(Arc::new(move || {
                        control_for_draining.is_local_draining()
                    })),
                    node_admin: Some(Arc::new(move |req| control_for_admin.node_admin(req))),
                    raft_status: Some(Arc::new(move || control_for_status.status())),
                    _dir_lock: Some(Arc::new(lock)),
                },
                &specs,
                false,
            )
            .expect("open product ClusterRuntime");

            let server_task = tokio::spawn(rpc.clone().serve(listener, {
                let control = Arc::clone(&control);
                let runtime = Arc::clone(&runtime);
                let backup_modes = Arc::clone(&backup_modes);
                let rpc_log = Arc::clone(&rpc_log);
                let (ca_sha256, leaf_spki_sha256) = {
                    let (ca, leaf) = rpc.tls_fingerprints();
                    (ca.to_owned(), leaf.to_owned())
                };
                move |peer: u64, method: u8, body: PeerBody| {
                    let control = Arc::clone(&control);
                    let runtime = Arc::clone(&runtime);
                    let backup_modes = Arc::clone(&backup_modes);
                    let rpc_log = Arc::clone(&rpc_log);
                    let ca_sha256 = ca_sha256.clone();
                    let leaf_spki_sha256 = leaf_spki_sha256.clone();
                    async move {
                        if peer_rpc::is_raft_method(method) {
                            return control.receive_raft(peer, method, &body).await;
                        }
                        if method == peer_rpc::PRIMARY_WRITE {
                            return runtime.receive_primary_rpc(body).await;
                        }
                        match method {
                            peer_rpc::ROUTING
                            | peer_rpc::ENSURE_ROUTE
                            | peer_rpc::HEARTBEAT
                            | peer_rpc::DEPART
                            | peer_rpc::COVERAGE
                            | peer_rpc::PRESENCE
                            | peer_rpc::NODE_ADMIN => tokio::task::spawn_blocking(move || {
                                control.receive_control(peer, method, &body)
                            })
                            .await
                            .map_err(|e| format!("control worker panicked: {e}"))?,
                            peer_rpc::STATUS => tokio::task::spawn_blocking(move || {
                                if let Some(reply) = control.data_status(peer, &body) {
                                    return peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string());
                                }
                                peer_rpc::reply(Ok(json!({
                                    "raft": control.status(),
                                    "storage": runtime.product_storage_status(),
                                })))
                                .map_err(|e| e.to_string())
                            })
                            .await
                            .map_err(|e| format!("status worker panicked: {e}"))?,
                            peer_rpc::BACKUP_SNAPSHOT => {
                                let phase = RecordedBackupPhase::from_wire(&body);
                                rpc_log
                                    .lock()
                                    .entry(node_id)
                                    .or_default()
                                    .push(RecordedBackupRpc {
                                        sender: peer,
                                        phase: phase.clone(),
                                    });
                                let mode = backup_modes
                                    .lock()
                                    .get(&node_id)
                                    .cloned()
                                    .unwrap_or(BackupPeerMode::HealthyV2);
                                match mode {
                                    BackupPeerMode::ObserveCapture { fault, finished } => {
                                        let scheduler = Arc::clone(&runtime.product().unwrap().scheduler);
                                        scheduler
                                            .run_backup(move || observe_peer_capture(&runtime, peer, &body, fault, finished))
                                            .await?
                                    }
                                    BackupPeerMode::CancelCut(cut) => {
                                        let scheduler = Arc::clone(&runtime.product().unwrap().scheduler);
                                        scheduler
                                            .run_backup(move || cut.handle(&runtime, peer, phase, &body))
                                            .await?
                                    }
                                    BackupPeerMode::HoldHints {
                                        both_assembled,
                                        refuse,
                                    } => {
                                        let scheduler = Arc::clone(&runtime.product().unwrap().scheduler);
                                        let reply = scheduler
                                            .run_backup(move || {
                                                runtime.handle_backup_snapshot_rpc(peer, &body)
                                            })
                                            .await??;
                                        if phase == RecordedBackupPhase::HintsChunkV2 {
                                            if !matches!(
                                                peer_rpc::decode_reply::<BackupRpcReply>(&reply),
                                                Ok(BackupRpcReply::HintsAckV2 {
                                                    received_chunks: 1,
                                                    complete: true,
                                                })
                                            ) {
                                                return Err(format!(
                                                    "node-{node_id} did not assemble its hints"
                                                ));
                                            }
                                            // Still inside the real RPC 37 server deadline.
                                            both_assembled.wait().await;
                                            if refuse {
                                                return peer_rpc::reply::<BackupRpcReply>(Err(
                                                    "injected hints refusal".into(),
                                                ))
                                                .map_err(|e| e.to_string());
                                            }
                                        }
                                        Ok(reply)
                                    }
                                    BackupPeerMode::HealthyV2 | BackupPeerMode::RefusePhases { .. } => {
                                        if let BackupPeerMode::RefusePhases {
                                            phases,
                                            leader,
                                            releases_at_abort,
                                        } = mode {
                                            if phases.contains(&phase) {
                                                return peer_rpc::reply::<BackupRpcReply>(Err(format!(
                                                    "injected refusal of {phase:?}"
                                                )))
                                                .map_err(|e| e.to_string());
                                            }
                                            if phase == RecordedBackupPhase::AbortV2 {
                                                releases_at_abort.store(
                                                    leader.release_barrier.load(Ordering::SeqCst),
                                                    Ordering::SeqCst,
                                                );
                                            }
                                        }
                                        tokio::task::spawn_blocking(move || {
                                            runtime.handle_backup_snapshot_rpc(peer, &body)
                                        })
                                        .await
                                        .map_err(|e| format!("backup worker panicked: {e}"))?
                                    }
                                    BackupPeerMode::LegacyPreRpc37 => {
                                        Err("unknown peer RPC method".to_owned())
                                    }
                                    BackupPeerMode::LegacyV1Rpc37 => {
                                        match serde_json::from_slice::<LegacyV1BackupRpcRequest>(
                                            &body,
                                        ) {
                                            Err(err) => Err(format!(
                                                "legacy backup V1 RPC 37 decoder rejected request: {err}"
                                            )),
                                            Ok(v1_req) => Err(format!(
                                                "unexpected legacy V1 RPC 37 request sent to V1 peer: {v1_req:?}"
                                            )),
                                        }
                                    }
                                    BackupPeerMode::ProtocolVersionMismatch(protocol_version) => {
                                        peer_rpc::reply(Ok(BackupRpcReply::CapabilitiesV2 {
                                            protocol_version,
                                            node_id,
                                            ca_sha256,
                                            leaf_spki_sha256,
                                            max_hints_frame_bytes:
                                                peer_rpc::BACKUP_SNAPSHOT_MAX_REQUEST_BYTES,
                                        }))
                                        .map_err(|e| e.to_string())
                                    }
                                    BackupPeerMode::MixedCa(foreign_ca) => {
                                        peer_rpc::reply(Ok(BackupRpcReply::CapabilitiesV2 {
                                            protocol_version: BACKUP_PROTOCOL_V2,
                                            node_id,
                                            ca_sha256: foreign_ca,
                                            leaf_spki_sha256,
                                            max_hints_frame_bytes:
                                                peer_rpc::BACKUP_SNAPSHOT_MAX_REQUEST_BYTES,
                                        }))
                                        .map_err(|e| e.to_string())
                                    }
                                    BackupPeerMode::WrongNodeId(reported_id) => {
                                        peer_rpc::reply(Ok(BackupRpcReply::CapabilitiesV2 {
                                            protocol_version: BACKUP_PROTOCOL_V2,
                                            node_id: reported_id,
                                            ca_sha256,
                                            leaf_spki_sha256,
                                            max_hints_frame_bytes:
                                                peer_rpc::BACKUP_SNAPSHOT_MAX_REQUEST_BYTES,
                                        }))
                                        .map_err(|e| e.to_string())
                                    }
                                    BackupPeerMode::UnexpectedProbeReply => {
                                        peer_rpc::reply(Ok(BackupRpcReply::ReleasedV2 {
                                            released: false,
                                        }))
                                        .map_err(|e| e.to_string())
                                    }
                                }
                            }
                            _ => tokio::task::spawn_blocking(move || {
                                runtime.receive_product_rpc(peer, method, &body)
                            })
                            .await
                            .map_err(|e| format!("data worker panicked: {e}"))?,
                        }
                    }
                }
            }));
            tasks.push(server_task.abort_handle());

            nodes.insert(
                node_id,
                NodeHarness {
                    id: node_id,
                    dir,
                    rpc,
                    control,
                    runtime,
                    counters,
                },
            );
        }

        nodes[&1]
            .control
            .initialize_genesis_voter()
            .await
            .expect("initialize 3-node Raft genesis voter");

        // Wait for a stable Raft leader, bootstrap the RF=2 tablet catalog, and wait until all
        // three nodes persist the exact same settled cut point K.
        let deadline = Instant::now() + Duration::from_secs(20);
        let leader_id = loop {
            if let Some(leader) = nodes.values().find(|n| {
                n.control.voter.is_raft_leader() && n.control.current_leader() == Some(n.id)
            }) {
                let control = Arc::clone(&leader.control);
                let specs_clone = specs.clone();
                tokio::task::spawn_blocking(move || {
                    control.bootstrap_catalog_if_needed(&specs_clone);
                })
                .await
                .expect("join bootstrap_catalog_if_needed");

                let digests: Vec<Option<String>> = nodes
                    .values()
                    .map(|n| {
                        n.control
                            .local_backup_inspection(CLUSTER_NAME, TABLET_COUNT, &genesis_peers)
                            .ok()
                            .map(|ins| ins.cut_point_sha256)
                    })
                    .collect();
                if digests.iter().all(Option::is_some)
                    && digests[0] == digests[1]
                    && digests[1] == digests[2]
                    && leader.control.current_leader() == Some(leader.id)
                {
                    break leader.id;
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for 3-node Raft leader and settled catalog"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        };

        let followers: Vec<u64> = (1..=3u64).filter(|&id| id != leader_id).collect();
        assert_eq!(followers.len(), 2);
        // `followers` is sorted ascending, so `followers[1]` is always node 2 or 3; node 1 is
        // always healthy (leader or healthy_follower) and establishes the cluster CA in Phase 0.

        let cluster = Self {
            _temp: temp,
            nodes,
            specs,
            genesis_peers,
            leader_id,
            healthy_follower_id: followers[0],
            compat_peer_id: followers[1],
            backup_modes,
            rpc_log,
            tasks,
            next_write_seq: 1,
        };
        cluster.wait_for_primary_leases().await;
        cluster.reset_observations();
        cluster
    }

    fn leader(&self) -> &NodeHarness {
        &self.nodes[&self.leader_id]
    }

    fn healthy_follower(&self) -> &NodeHarness {
        &self.nodes[&self.healthy_follower_id]
    }

    fn set_compat_mode(&self, mode: BackupPeerMode) {
        self.backup_modes.lock().insert(self.compat_peer_id, mode);
    }

    fn reset_observations(&self) {
        self.rpc_log.lock().clear();
        for node in self.nodes.values() {
            node.counters.reset();
        }
    }

    fn recorded_backup_rpcs(&self, node_id: u64) -> Vec<RecordedBackupRpc> {
        self.rpc_log
            .lock()
            .get(&node_id)
            .cloned()
            .unwrap_or_default()
    }

    fn recorded_phases(&self, node_id: u64) -> Vec<RecordedBackupPhase> {
        self.recorded_backup_rpcs(node_id)
            .into_iter()
            .map(|r| r.phase)
            .collect()
    }

    async fn refresh_heartbeats(&self) {
        for node in self.nodes.values() {
            let runtime = Arc::clone(&node.runtime);
            tokio::task::spawn_blocking(move || runtime.product_heartbeat())
                .await
                .expect("join product_heartbeat");
        }
    }

    async fn wait_for_primary_leases(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            self.refresh_heartbeats().await;
            if self
                .nodes
                .values()
                .all(|n| n.runtime.readiness_check().is_ok())
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for primary leases across 3 loopback nodes"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn start_cut(
        &self,
        cut_id: &str,
        wait_ms: u64,
    ) -> Result<serde_json::Value, ClusterHttpError> {
        self.observe_start_cut(cut_id, wait_ms).await.0
    }

    async fn observe_start_cut(
        &self,
        cut_id: &str,
        wait_ms: u64,
    ) -> ObservedCut<Result<serde_json::Value, ClusterHttpError>> {
        let runtime = Arc::clone(&self.leader().runtime);
        let cut_id = cut_id.to_owned();
        tokio::task::spawn_blocking(move || {
            observe_cut(|| runtime.start_online_backup_cut_v2(Some(cut_id), Some(wait_ms)))
        })
        .await
        .expect("join start_online_backup_cut_v2")
    }

    fn spec_for_primary(&self, primary_id: u64) -> InitialTabletSpec {
        self.specs
            .iter()
            .find(|s| s.primary == NodeId(primary_id))
            .cloned()
            .unwrap_or_else(|| {
                panic!("expected at least one tablet with primary node-{primary_id}")
            })
    }

    fn tablet_watermarks(&self, node_id: u64, tablet_id: TabletId) -> (TabletSeq, TabletSeq) {
        let pool = self.nodes[&node_id]
            .runtime
            .product_node()
            .expect("storage node")
            .1
            .pool
            .read();
        let fence = pool
            .tablet_fence_state(tablet_id)
            .expect("tablet fence state");
        (fence.durable_seq, fence.committed_seq)
    }

    /// Executes real replicated writes targeting a tablet owned by `leader_id`, a tablet owned by
    /// `healthy_follower_id`, and an end-to-end `ingest_remote_write` call on the leader, verifying
    /// that neither writes nor replication are frozen.
    async fn assert_write_paths_available(&mut self, tag: &str) {
        self.refresh_heartbeats().await;

        for target_primary in [self.leader_id, self.healthy_follower_id] {
            let spec = self.spec_for_primary(target_primary);
            let secondary_id = spec.secondary.expect("RF=2 tablet must have secondary").0;
            let (before_dur, before_com) = self.tablet_watermarks(target_primary, spec.tablet_id);
            let (before_sec_dur, _) = self.tablet_watermarks(secondary_id, spec.tablet_id);

            let seq_tag = self.next_write_seq;
            self.next_write_seq += 1;
            let sub = make_tablet_write(&spec, seq_tag, &format!("backup_probe_compat_{tag}"));
            let leader_rt = Arc::clone(&self.leader().runtime);
            let (tickets, quota) = tokio::task::spawn_blocking(move || {
                leader_rt
                    .product_write(NodeId(target_primary), vec![sub])
                    .expect("replicated primary write must succeed when not frozen")
            })
            .await
            .expect("join product_write");
            assert!(quota.is_none(), "unexpected quota error on write ({tag})");
            assert_eq!(tickets.len(), 1);

            let (after_dur, after_com) = self.tablet_watermarks(target_primary, spec.tablet_id);
            let (after_sec_dur, _) = self.tablet_watermarks(secondary_id, spec.tablet_id);
            assert!(
                after_dur > before_dur && after_com > before_com,
                "primary node-{target_primary} tablet {:?} watermarks must advance ({tag}): before=({before_dur:?},{before_com:?}) after=({after_dur:?},{after_com:?})",
                spec.tablet_id
            );
            assert!(
                after_sec_dur > before_sec_dur,
                "secondary node-{secondary_id} tablet {:?} durable_seq must advance ({tag}): before={before_sec_dur:?} after={after_sec_dur:?}",
                spec.tablet_id
            );
        }

        // Also exercise full HTTP Remote Write V1 routing + replication through ClusterRuntime.
        let rw_seq = self.next_write_seq;
        self.next_write_seq += 1;
        let ts_ms = (now_unix_ms() as i64).saturating_add(rw_seq as i64);
        let metric = format!("backup_probe_compat_rw_{tag}");
        let step = rw_seq.to_string();
        let mut pb = Vec::new();
        encode_series(
            &mut pb,
            &[
                (b"__name__".as_slice(), metric.as_bytes()),
                (b"step".as_slice(), step.as_bytes()),
            ],
            &[RemoteSample {
                timestamp: ts_ms,
                value: rw_seq as f64,
            }],
        );
        let leader_rt = Arc::clone(&self.leader().runtime);
        let summary = tokio::task::spawn_blocking(move || {
            leader_rt
                .ingest_remote_write("/api/v1/write", &[], WriteProtocol::V1, &pb, &pb)
                .expect("ingest_remote_write must succeed when backup is not frozen")
        })
        .await
        .expect("join ingest_remote_write");
        assert_eq!(summary.floats, 1);
    }

    /// Verifies that no V2 backup session, coordinator receipt/job, backup directory/files,
    /// maintenance pause, or metadata freeze were left behind on any node after a Phase 0 abort.
    fn assert_clean_phase0_abort_state(&self, cut_id: &str, tag: &str) {
        // 1) Leader never entered Phase 2+ control-plane barrier callbacks.
        let (begin, verify, release, wait_applied, local_inspect) =
            self.leader().counters.snapshot();
        assert_eq!(
            (begin, verify, release, wait_applied),
            (0, 0, 0, 0),
            "leader must abort in Phase 0 before barrier/freeze ({tag})"
        );
        assert_eq!(
            local_inspect, 1,
            "leader should run only the pre-probe local_inspection before Phase 0 ({tag})"
        );

        // 2) Remote targets received ONLY Phase 0 ProbeCapabilitiesV2 from the leader.
        for peer_id in [self.healthy_follower_id, self.compat_peer_id] {
            let rpcs = self.recorded_backup_rpcs(peer_id);
            assert_eq!(
                rpcs,
                vec![RecordedBackupRpc {
                    sender: self.leader_id,
                    phase: RecordedBackupPhase::ProbeCapabilitiesV2,
                }],
                "node-{peer_id} must receive only ProbeCapabilitiesV2 and never ReserveV2/FreezeV2/V1 fallback ({tag})"
            );
            let (p_begin, p_verify, p_release, p_wait, p_inspect) =
                self.nodes[&peer_id].counters.snapshot();
            assert_eq!(
                (p_begin, p_verify, p_release, p_wait, p_inspect),
                (0, 0, 0, 0, 0),
                "follower node-{peer_id} must not execute backup control callbacks ({tag})"
            );
        }

        // 3) No coordinator job/receipt, no node session, no backups-v2 directory/files, and no
        // residual maintenance or metadata freeze on any node.
        for (&node_id, node) in &self.nodes {
            assert!(node.counters.raft_image_digests.lock().is_empty());
            let product = node.runtime.product().expect("product runtime");
            {
                let v2 = product.backup_v2.lock();
                assert!(
                    v2.node_sessions.is_empty(),
                    "node-{node_id} must not retain backup V2 sessions after Phase 0 abort ({tag})"
                );
                assert!(
                    v2.coordinator_jobs.is_empty(),
                    "node-{node_id} must not retain coordinator jobs or partial receipts after Phase 0 abort ({tag})"
                );
            }
            assert!(
                !node.dir.join(BACKUPS_V2_DIR_NAME).exists(),
                "node-{node_id} must not create backups-v2/ during Phase 0 abort ({tag})"
            );
            assert!(
                !node.dir.join(BACKUPS_V2_DIR_NAME).join(cut_id).exists(),
                "node-{node_id} must not create backups-v2/{cut_id} during Phase 0 abort ({tag})"
            );
            assert!(
                !node.dir.join(BACKUPS_V1_DIR_NAME).exists(),
                "node-{node_id} must not touch legacy backups/ directory ({tag})"
            );
            assert!(
                product.maintenance_gate.try_enter_step().is_some(),
                "node-{node_id} maintenance_gate must not remain paused ({tag})"
            );
            let mut updates: Families = BTreeMap::new();
            updates.insert(
                format!("probe_compat_meta_{tag}_{node_id}"),
                vec![PersistedMetricRecord {
                    kind: "gauge".to_owned(),
                    help: "verify metadata gate remains unfrozen".to_owned(),
                    unit: String::new(),
                }],
            );
            node.runtime
                .apply_local_metadata(ScopeId::DEFAULT, &updates)
                .unwrap_or_else(|e| {
                    panic!("node-{node_id} metadata gate must remain unfrozen ({tag}): {e}")
                });
        }
    }
}

fn make_tablet_write(
    spec: &InitialTabletSpec,
    seq_tag: u64,
    metric_name: &str,
) -> RoutedTabletWrite {
    let mut payload_sha256 = [0u8; 32];
    payload_sha256[..8].copy_from_slice(&seq_tag.to_be_bytes());
    let mut batch = RoutedTabletWrite {
        scope_group: spec.scope_group,
        tablet_id: spec.tablet_id,
        epoch: spec.epoch,
        primary_node: spec.primary,
        secondary_node: spec.secondary,
        scope_id: ScopeId::DEFAULT,
        sub_batch_id: SubBatchId(u128::from(seq_tag)),
        payload_sha256,
        label_arena: Vec::new(),
        series: Vec::new(),
        exemplars: Vec::new(),
    };
    let ts_ms = (now_unix_ms() as i64).saturating_add(seq_tag as i64);
    batch.push_canonical_series(
        SlotId(spec.slot_range.start),
        &[
            CanonicalLabel::new("__name__", metric_name).expect("valid metric name"),
            CanonicalLabel::new("seq", seq_tag.to_string()).expect("valid seq label"),
        ],
        vec![RoutedSampleItem {
            timestamp_ms: ts_ms,
            start_timestamp_ms: ts_ms.saturating_sub(1_000),
            value: SampleValue::Float(seq_tag as f64),
        }],
    );
    batch
}

fn assert_normal_v2_phase_sequence(node_id: u64, phases: &[RecordedBackupPhase]) {
    let expected_prefix = [
        RecordedBackupPhase::ProbeCapabilitiesV2,
        RecordedBackupPhase::ReserveV2,
        RecordedBackupPhase::FreezeV2,
        RecordedBackupPhase::HintsChunkV2,
        RecordedBackupPhase::CaptureV2,
        RecordedBackupPhase::CheckV2,
        RecordedBackupPhase::ReleaseV2,
        RecordedBackupPhase::FinalizeV2,
    ];
    assert!(
        phases.len() >= expected_prefix.len(),
        "node-{node_id} received too few V2 phases: {phases:?}"
    );
    assert_eq!(
        &phases[..expected_prefix.len()],
        &expected_prefix,
        "node-{node_id} V2 phase order mismatch: {phases:?}"
    );
    assert!(
        phases[expected_prefix.len()..]
            .iter()
            .all(|p| *p == RecordedBackupPhase::FinalizeStatusV2),
        "node-{node_id} trailing phases after FinalizeV2 must only be FinalizeStatusV2: {phases:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase0_aborts_before_reserve_or_freeze_when_peer_lacks_backup_v2_rpc() {
    let mut cluster = LoopbackBackupCluster::start().await;
    cluster
        .assert_write_paths_available("baseline_old_node")
        .await;

    let cases = [
        (
            "cut-legacy-pre37",
            "pre_rpc37",
            BackupPeerMode::LegacyPreRpc37,
            "unknown peer RPC method",
        ),
        (
            "cut-legacy-v1-rpc37",
            "legacy_v1_rpc37",
            BackupPeerMode::LegacyV1Rpc37,
            "unknown variant",
        ),
    ];

    for (cut_id, tag, mode, expected_reason) in cases {
        cluster.set_compat_mode(mode);
        cluster.reset_observations();

        let err = cluster
            .start_cut(cut_id, 5_000)
            .await
            .expect_err("Phase 0 probe must fail closed against unupgraded node");
        assert_eq!(
            err.status_code, 503,
            "Phase 0 legacy rejection must return 503 unavailable ({tag}): {err:?}"
        );
        assert!(
            err.message
                .contains(&format!("node-{}", cluster.compat_peer_id))
                && err.message.contains("capability probe")
                && err.message.contains("refusing fallback")
                && err.message.contains(expected_reason),
            "unexpected Phase 0 error message ({tag}): {}",
            err.message
        );

        cluster.assert_clean_phase0_abort_state(cut_id, tag);
        cluster.assert_write_paths_available(tag).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase0_aborts_before_reserve_or_freeze_on_capability_mismatch() {
    let mut cluster = LoopbackBackupCluster::start().await;
    cluster
        .assert_write_paths_available("baseline_capability_mismatch")
        .await;

    let wrong_id = cluster.compat_peer_id + 100;
    let cases = [
        (
            "cut-proto-v1",
            "protocol_v1",
            BackupPeerMode::ProtocolVersionMismatch(1),
            "does not support backup V2 protocol",
        ),
        (
            "cut-mixed-ca",
            "mixed_ca",
            BackupPeerMode::MixedCa("f".repeat(64)),
            "mixed CA detected",
        ),
        (
            "cut-wrong-node-id",
            "wrong_node_id",
            BackupPeerMode::WrongNodeId(wrong_id),
            "does not support backup V2 protocol",
        ),
        (
            "cut-unexpected-reply",
            "unexpected_reply",
            BackupPeerMode::UnexpectedProbeReply,
            "unexpected capability probe reply",
        ),
    ];

    for (cut_id, tag, mode, expected_reason) in cases {
        cluster.set_compat_mode(mode);
        cluster.reset_observations();

        let (result, warnings) = cluster.observe_start_cut(cut_id, 5_000).await;
        let err = result
            .expect_err("Phase 0 probe must reject capability mismatch before ReserveV2/FreezeV2");
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["stage"], "ProbeCapabilitiesV2");
        assert!(warnings[0].get("cleanup_ms").is_none());
        // Never trust the reply's self-reported ID, or assign a mixed CA to one side.
        assert_eq!(
            warnings[0]["target_node"].as_u64(),
            (tag != "mixed_ca").then_some(cluster.compat_peer_id)
        );
        assert_eq!(
            err.status_code, 503,
            "Phase 0 capability mismatch must return 503 unavailable ({tag}): {err:?}"
        );
        assert!(
            err.message
                .contains(&format!("node-{}", cluster.compat_peer_id))
                && err.message.contains(expected_reason),
            "unexpected capability mismatch error ({tag}): {}",
            err.message
        );

        cluster.assert_clean_phase0_abort_state(cut_id, tag);
        cluster.assert_write_paths_available(tag).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_v2_cluster_completes_cut_and_preserves_writes_after_phase0_abort() {
    let mut cluster = LoopbackBackupCluster::start().await;
    cluster.assert_write_paths_available("pre_cut").await;

    // First prove a Phase 0 abort leaves zero lingering reservation/freeze that could block a
    // subsequent V2 cut once the peer is upgraded.
    cluster.set_compat_mode(BackupPeerMode::LegacyPreRpc37);
    cluster.reset_observations();
    let aborted = cluster
        .start_cut("cut-aborted-first", 5_000)
        .await
        .expect_err("unupgraded peer must abort in Phase 0");
    assert_eq!(aborted.status_code, 503);
    cluster.assert_clean_phase0_abort_state("cut-aborted-first", "pre_upgrade_abort");
    cluster
        .assert_write_paths_available("between_abort_and_healthy")
        .await;

    // The phase-0 probe persisted one scope on each node. Give one peer a second
    // scope with the same families and an empty catalog as can occur on reload.
    let peer = &cluster.nodes[&cluster.compat_peer_id];
    let families = peer.runtime.local_metadata(ScopeId::DEFAULT, None);
    peer.runtime
        .apply_local_metadata(ScopeId::FIRST_ALLOCATABLE, &families)
        .unwrap();
    peer.runtime
        .metadata_by_scope
        .write()
        .entry(ScopeId::PLATFORM)
        .or_default();

    // Now simulate the peer upgraded to V2 and run the normal control cut through the exact
    // same production coordinator entry point.
    let (finished, receiver) = std::sync::mpsc::channel();
    cluster.set_compat_mode(BackupPeerMode::ObserveCapture {
        fault: None,
        finished,
    });
    cluster.reset_observations();
    let cut_id = "cut-healthy-v2-control";
    let (resp, warnings) = cluster.observe_start_cut(cut_id, 15_000).await;
    let resp = resp.expect("healthy 3-node V2 cluster must complete online backup cut");
    let (reply, peer_warnings) = receiver.try_recv().unwrap();
    assert!(warnings.is_empty() && peer_warnings.is_empty());
    let BackupRpcReply::CapturedV2(captured) = peer_rpc::decode_reply(&reply).unwrap() else {
        panic!("expected the peer's CaptureV2 summary");
    };
    assert_eq!(captured.node_id, cluster.compat_peer_id);
    assert_eq!(resp["state"].as_str(), Some("complete"));
    assert_eq!(resp["cut_id"].as_str(), Some(cut_id));

    let receipt: CutReceiptV2 =
        serde_json::from_value(resp["receipt"].clone()).expect("parse CutReceiptV2");
    assert_eq!(receipt.format, V2_RECEIPT_FORMAT);
    assert_eq!(receipt.cut_id, cut_id);
    assert_eq!(receipt.cluster, CLUSTER_NAME);
    assert_eq!(receipt.rf, 2);
    assert_eq!(receipt.leader_node_id, cluster.leader_id);
    assert!(receipt.check_passed);
    assert_eq!(receipt.nodes.len(), 3);
    assert_eq!(
        receipt.source_ca_sha256,
        cluster.leader().rpc.tls_fingerprints().0
    );
    assert_eq!(
        receipt
            .source_leaf_spki_sha256_by_node
            .keys()
            .copied()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([1u64, 2, 3])
    );

    // Verify full ordered V2 RPC phases on both remote followers and leader barrier execution.
    for peer_id in [cluster.healthy_follower_id, cluster.compat_peer_id] {
        let phases = cluster.recorded_phases(peer_id);
        assert_normal_v2_phase_sequence(peer_id, &phases);
    }
    let (begin, verify, release, wait_applied, _inspect) = cluster.leader().counters.snapshot();
    assert_eq!(begin, 1, "leader must acquire catalog barrier once");
    assert_eq!(verify, 1, "leader must verify final barrier once");
    assert_eq!(release, 1, "only the guard may release the leader barrier");
    assert_eq!(
        wait_applied, 1,
        "leader local FreezeV2 must settle at barrier log L once"
    );

    // Verify per-node on-disk V2 artifacts (owner.json, complete.json, payload/raft-state.json).
    let mut seen_nodes = BTreeSet::new();
    for rn in &receipt.nodes {
        assert!(seen_nodes.insert(rn.node_id));
        let node = &cluster.nodes[&rn.node_id];
        let snap_dir = node.dir.join(BACKUPS_V2_DIR_NAME).join(cut_id);
        assert!(
            snap_dir.is_dir(),
            "missing snapshot dir {}",
            snap_dir.display()
        );
        let expected_snap_dir =
            std::fs::canonicalize(&snap_dir).unwrap_or_else(|_| snap_dir.clone());
        assert_eq!(PathBuf::from(&rn.snapshot_dir), expected_snap_dir);

        let owner_raw = std::fs::read(snap_dir.join(OWNER_FILE_NAME)).expect("read owner.json");
        let owner: BackupOwnerFile = serde_json::from_slice(&owner_raw).expect("parse owner.json");
        assert_eq!(owner.format, V2_OWNER_FORMAT);
        assert_eq!(owner.cut_id, cut_id);
        assert_eq!(owner.attempt, receipt.attempt);
        assert_eq!(owner.node_id, rn.node_id);
        assert_eq!(owner.nonce, rn.owner.nonce);
        assert_eq!(owner.coordinator_node_id, cluster.leader_id);

        let complete_raw =
            std::fs::read(snap_dir.join(COMPLETE_FILE_NAME)).expect("read complete.json");
        assert_eq!(
            crate::peer_tls::sha256_hex(&complete_raw),
            rn.complete_sha256,
            "complete.json digest mismatch on node-{}",
            rn.node_id
        );
        let manifest: NodeCompleteManifestV2 =
            serde_json::from_slice(&complete_raw).expect("parse complete.json");
        assert_eq!(manifest.format, V2_NODE_COMPLETE_FORMAT);
        assert_eq!(manifest.cut_id, cut_id);
        assert_eq!(manifest.attempt, receipt.attempt);
        assert_eq!(manifest.node_id, rn.node_id);
        assert_eq!(manifest.cut_point_sha256, receipt.cut_point_sha256);
        if rn.node_id == captured.node_id {
            assert_eq!(captured.files, manifest.total_files);
            assert_eq!(captured.bytes, manifest.total_bytes);
        }
        assert!(
            manifest.files.iter().all(|f| f.path != COMPLETE_FILE_NAME),
            "complete.json must remain outside payload/"
        );

        let payload_dir = snap_dir.join(PAYLOAD_DIR_NAME);
        assert!(payload_dir.join("tablet-enrolled").is_file());
        assert!(payload_dir.join("tablet-identity.json").is_file());
        assert!(payload_dir.join("raft-state.json").is_file());
        assert!(payload_dir.join(format!("node-{}", rn.node_id)).is_dir());

        let meta = std::fs::read(payload_dir.join("cluster_meta.json")).unwrap();
        assert_eq!(
            meta,
            std::fs::read(node.dir.join("cluster_meta.json")).unwrap()
        );
        assert_eq!(
            manifest.metadata_snapshot,
            crate::runtime::metadata::MetadataFreezeSnapshot {
                has_file: true,
                sha256: Some(crate::peer_tls::sha256_hex(&meta)),
                bytes: meta.len() as u64,
                scopes: if rn.node_id == peer.id { 2 } else { 1 },
            }
        );

        let raft_path = payload_dir.join("raft-state.json");
        let raft_bytes = std::fs::read(&raft_path).unwrap();
        let raft_entry = manifest
            .files
            .iter()
            .find(|f| f.path == "raft-state.json")
            .unwrap();
        assert_eq!(raft_entry.bytes, raft_bytes.len() as u64);
        assert_eq!(raft_entry.sha256, crate::peer_tls::sha256_hex(&raft_bytes));
        assert_eq!(
            node.counters.raft_image_digests.lock().as_slice(),
            std::slice::from_ref(&raft_entry.sha256),
            "each capture must archive exactly one complete durable Raft image"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                raft_path.metadata().unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        // Exercise the same payload allowlist and disk readers used by offline V2 restore.
        let archived = inspect_backup_node_dir(&payload_dir).expect("inspect V2 payload");
        assert_eq!(archived.node_id, rn.node_id);
        assert_eq!(archived.cluster_name, receipt.cluster);
        assert_eq!(archived.tablets, TABLET_COUNT);
        assert_eq!(archived.genesis_peers, cluster.genesis_peers);
        assert_eq!(archived.rf, receipt.rf);
        assert_eq!(archived.cut_point, receipt.cut_point);
        assert_eq!(archived.cut_point_sha256, receipt.cut_point_sha256);
        assert_eq!(
            archived.expected_tablets_sha256,
            receipt.expected_tablets_sha256
        );
        assert_eq!(archived.cluster_meta_sha256, rn.cluster_meta_sha256);

        // Post-cut freeze gates must all be released on every node.
        let product = node.runtime.product().expect("product runtime");
        assert!(
            product.maintenance_gate.try_enter_step().is_some(),
            "node-{} maintenance_gate must be released after V2 cut",
            rn.node_id
        );
    }
    assert_eq!(seen_nodes, BTreeSet::from([1u64, 2, 3]));

    // A late local capture for this exact session must still fail at the released
    // write gate, without attributing any result to the skipped metadata check.
    let leader = cluster.leader();
    let local = receipt
        .nodes
        .iter()
        .find(|n| n.node_id == leader.id)
        .unwrap();
    let owner = BackupFreezeOwner {
        cut_id: receipt.cut_id.clone(),
        attempt: receipt.attempt.clone(),
        nonce: local.owner.nonce.clone(),
    };
    let original = leader
        .runtime
        .product()
        .unwrap()
        .writes
        .verify_backup_freeze_active(&owner, local.generation)
        .unwrap_err();
    let capture = BackupRpcRequest::CaptureV2 {
        cut_id: owner.cut_id,
        attempt: owner.attempt,
        nonce: owner.nonce,
        generation: local.generation,
        expected_hints_sha256: hints_digest_sha256(&[]),
        expected_cut_point_sha256: local.cut_point_sha256.clone(),
    };
    let (result, warnings) = observe_cut(|| leader.runtime.call_cut_rpc(leader.id, &capture));
    let (failure, error) = result.unwrap_err();
    assert_eq!(failure.kind, "local_error");
    assert_eq!(failure.target, Some(leader.id));
    assert_eq!(error, original.message);
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        warnings[0],
        json!({
            "message": "V2 backup capture failed",
            "local_node": leader.id,
            "stage": "write_freeze",
            "stage_ms": warnings[0]["stage_ms"].as_u64().unwrap(),
            "capture_ms": warnings[0]["capture_ms"].as_u64().unwrap(),
            "freeze_check": "entry",
        })
    );

    // Subsequent writes and metadata updates remain fully available after the normal V2 cut.
    cluster
        .assert_write_paths_available("post_healthy_cut")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hints_reach_both_followers_before_either_reply_and_abort_on_refusal() {
    use RecordedBackupPhase::*;

    let cluster = LoopbackBackupCluster::start().await;
    let cut_id = "cut-overlapping-hints";
    let first = cluster.healthy_follower_id;
    let followers = [first, cluster.compat_peer_id];
    // In the serial coordinator the first follower waits for a request that
    // cannot be dispatched until this very reply has been received.
    let hold_replies = |refuse_first: bool| {
        cluster.reset_observations();
        let both_assembled = Arc::new(tokio::sync::Barrier::new(2));
        for id in followers {
            cluster.backup_modes.lock().insert(
                id,
                BackupPeerMode::HoldHints {
                    both_assembled: Arc::clone(&both_assembled),
                    refuse: refuse_first && id == first,
                },
            );
        }
    };

    hold_replies(true);
    let (result, warnings) = cluster.observe_start_cut(cut_id, 0).await;
    let err = result.unwrap_err();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["stage"], "HintsChunkV2");
    assert_eq!(warnings[0]["target_node"], first);
    assert_eq!(warnings[0]["failure"], "rpc_error_reply");
    assert_eq!(err.status_code, 503);
    assert!(
        err.message
            .contains(&format!("HintsChunkV2 failed on node-{first}"))
            && err.message.contains("injected hints refusal"),
        "{err:?}"
    );
    for id in followers {
        assert_eq!(
            cluster.recorded_phases(id),
            [
                ProbeCapabilitiesV2,
                ReserveV2,
                FreezeV2,
                HintsChunkV2,
                ReleaseV2,
                AbortV2,
            ]
        );
    }
    let (begin, verify, release, _, _) = cluster.leader().counters.snapshot();
    assert_eq!((begin, verify, release), (1, 0, 1));
    for node in cluster.nodes.values() {
        let product = node.runtime.product().unwrap();
        assert!(product.backup_v2.lock().coordinator_jobs.is_empty());
        assert!(product.backup_v2.lock().node_sessions.is_empty());
        assert!(!node.dir.join(BACKUPS_V2_DIR_NAME).join(cut_id).exists());
        assert!(product.maintenance_gate.try_enter_step().is_some());
    }

    hold_replies(false);
    let data = cluster.start_cut(cut_id, 15_000).await.unwrap();
    assert_eq!(data["state"], "complete");
    assert_eq!(data["receipt"]["check_passed"], true);
    assert_eq!(data["receipt"]["nodes"].as_array().unwrap().len(), 3);
    for id in followers {
        assert_normal_v2_phase_sequence(id, &cluster.recorded_phases(id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_rechecks_metadata_after_waiting_for_the_pool() {
    use RecordedBackupPhase::*;

    let mut cluster = LoopbackBackupCluster::start().await;
    let cut_id = "cut-metadata-lost";
    let peer = cluster.compat_peer_id;
    for (fault, stage, check) in [
        (
            CaptureFault::UnfreezeMetadataAtPool,
            "metadata_freeze",
            "after_pool",
        ),
        (
            CaptureFault::ExistingStore,
            "strict_snapshot_io",
            "after_pool",
        ),
        (
            CaptureFault::ExistingFile("tablet-identity.json"),
            "copy_file",
            "after_snapshot",
        ),
        (
            CaptureFault::ExistingFile("raft-state.json"),
            "write_raft_image",
            "after_raft_export",
        ),
    ] {
        cluster.reset_observations();
        let (finished, receiver) = std::sync::mpsc::channel();
        cluster.set_compat_mode(BackupPeerMode::ObserveCapture {
            fault: Some(fault.clone()),
            finished,
        });
        let (result, warnings) = cluster.observe_start_cut(cut_id, 0).await;
        let error = result.unwrap_err();
        let (reply, events) = receiver.try_recv().unwrap();
        let original = peer_rpc::decode_reply::<BackupRpcReply>(&reply).unwrap_err();
        assert_eq!(error.status_code, 503);
        assert_eq!(
            error.message,
            format!("CaptureV2 failed on node-{peer}: node-{peer}: {original}")
        );
        if matches!(fault, CaptureFault::UnfreezeMetadataAtPool) {
            assert_eq!(
                original.to_string(),
                "metadata freeze not active during CaptureV2"
            );
        }
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["stage"], "CaptureV2");
        assert_eq!(warnings[0]["target_node"], peer);
        assert_eq!(warnings[0]["failure"], "rpc_error_reply");
        assert_eq!(warnings[0]["registration"], "before");

        // Exact allowlist on the receiving worker, including failures whose
        // original RPC reply contains private paths. Unreached work stays absent.
        assert_eq!(events.len(), 1);
        let event = &events[0];
        let mut expected = json!({
            "message": "V2 backup capture failed",
            "local_node": peer,
            "stage": stage,
            "stage_ms": event["stage_ms"].as_u64().unwrap(),
            "capture_ms": event["capture_ms"].as_u64().unwrap(),
            "freeze_check": check,
            "metadata_frozen_at_check": !matches!(fault, CaptureFault::UnfreezeMetadataAtPool),
            "last_verified_remaining_ms": event["last_verified_remaining_ms"].as_u64().unwrap(),
            "pool_wait_ms": event["pool_wait_ms"].as_u64().unwrap(),
        });
        if matches!(fault, CaptureFault::ExistingFile(_)) {
            for key in ["snapshot_ms", "copy_ms", "file_sync_ms"] {
                expected[key] = json!(event[key].as_u64().unwrap());
            }
        }
        assert_eq!(event, &expected);
        let work_ms: u64 = [
            "stage_ms",
            "pool_wait_ms",
            "snapshot_ms",
            "copy_ms",
            "file_sync_ms",
        ]
        .iter()
        .filter_map(|&key| event[key].as_u64())
        .sum();
        assert!(work_ms <= event["capture_ms"].as_u64().unwrap());
        for id in [peer, cluster.healthy_follower_id] {
            assert_eq!(
                cluster.recorded_phases(id),
                [
                    ProbeCapabilitiesV2,
                    ReserveV2,
                    FreezeV2,
                    HintsChunkV2,
                    CaptureV2,
                    ReleaseV2,
                    AbortV2,
                ]
            );
        }
        for node in cluster.nodes.values() {
            let product = node.runtime.product().unwrap();
            let v2 = product.backup_v2.lock();
            assert!(v2.coordinator_jobs.is_empty());
            assert!(v2.node_sessions.is_empty());
            drop(v2);
            assert!(product.maintenance_gate.try_enter_step().is_some());
            assert!(!node.dir.join(BACKUPS_V2_DIR_NAME).join(cut_id).exists());
        }
        cluster.assert_write_paths_available(stage).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_rejects_stale_unsettled_or_unavailable_raft_images() {
    let cluster = LoopbackBackupCluster::start().await;
    let peer = cluster.compat_peer_id;
    let cut_id = "cut-invalid-raft-image";
    // A valid image taken before the next write_blank barrier has the wrong K, even
    // though the live peer will settle at the requested K0 during FreezeV2.
    let previous = cluster.nodes[&peer]
        .control
        .durable_raft_image_for_backup()
        .unwrap();
    let mut unsettled: serde_json::Value = serde_json::from_slice(&previous).unwrap();
    unsettled["committed"] = serde_json::Value::Null;
    for (image, stage, reason) in [
        (
            Ok(previous),
            "cut_point_mismatch",
            "archived raft-state.json cut point K_file mismatch",
        ),
        (
            Ok(serde_json::to_vec(&unsettled).unwrap()),
            "inspect_archive",
            "Raft log is not settled",
        ),
        (
            Err("Raft storage unavailable".to_owned()),
            "export_raft_image",
            "Raft storage unavailable",
        ),
    ] {
        cluster.reset_observations();
        let (finished, receiver) = std::sync::mpsc::channel();
        cluster.set_compat_mode(BackupPeerMode::ObserveCapture {
            fault: Some(CaptureFault::RaftImage(image)),
            finished,
        });
        let error = cluster.start_cut(cut_id, 0).await.unwrap_err();
        let (reply, events) = receiver.try_recv().unwrap();
        let original = peer_rpc::decode_reply::<BackupRpcReply>(&reply).unwrap_err();
        assert!(original.to_string().contains(reason), "{original}");
        assert_eq!(error.status_code, 503);
        assert_eq!(
            error.message,
            format!("CaptureV2 failed on node-{peer}: node-{peer}: {original}")
        );
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["stage"], stage);
        assert!(cluster.recorded_phases(peer).ends_with(&[
            RecordedBackupPhase::CaptureV2,
            RecordedBackupPhase::ReleaseV2,
            RecordedBackupPhase::AbortV2,
        ]));
        for node in cluster.nodes.values() {
            let v2 = node.runtime.product().unwrap().backup_v2.lock();
            assert!(v2.node_sessions.is_empty() && v2.coordinator_jobs.is_empty());
            drop(v2);
            assert!(!node.dir.join(BACKUPS_V2_DIR_NAME).join(cut_id).exists());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cut_requires_release_before_registration_and_preserves_the_first_error() {
    use RecordedBackupPhase::*;

    let mut cluster = LoopbackBackupCluster::start().await;
    let cut_id = "cut-release-refused";
    let peer = cluster.compat_peer_id;
    cluster
        .assert_write_paths_available("before_release_refusal")
        .await;

    // A refused release leaves this peer Checked and still frozen. Previously the
    // coordinator ignored the refusal and sent FinalizeV2 anyway. On an earlier
    // CheckV2 failure, release is still mandatory but cannot replace the first error.
    for (refused, first, verify_count) in [
        (vec![ReleaseV2], "ReleaseV2", 1),
        (vec![CheckV2, ReleaseV2], "CheckV2", 0),
    ] {
        cluster.reset_observations();
        let releases_at_abort = Arc::new(AtomicUsize::new(usize::MAX));
        cluster.set_compat_mode(BackupPeerMode::RefusePhases {
            phases: refused,
            leader: Arc::clone(&cluster.leader().counters),
            releases_at_abort: Arc::clone(&releases_at_abort),
        });
        let (result, warnings) = cluster.observe_start_cut(cut_id, 0).await;
        let err = result.expect_err("cut must abort");
        assert_eq!(err.status_code, 503);
        assert!(
            err.message
                .contains(&format!("{first} failed on node-{peer}")),
            "{err:?}"
        );
        assert!(
            err.message
                .contains(&format!("injected refusal of {first}")),
            "{err:?}"
        );
        // Exact field set: no returned error, peer payload, or owner identifiers.
        assert_eq!(warnings.len(), 1);
        let mut expected = json!({
            "message": "V2 backup cut failed",
            "local_node": cluster.leader_id,
            "status_code": 503,
            "stage": first,
            "stage_ms": warnings[0]["stage_ms"].as_u64().unwrap(),
            "registration": "before",
            "failure": "rpc_error_reply",
            "target_node": peer,
            "cleanup_ms": warnings[0]["cleanup_ms"].as_u64().unwrap(),
        });
        if first == "CheckV2" {
            expected["cleanup_release_failed_node"] = json!(peer);
        }
        assert_eq!(warnings[0], expected);
        let (begin, verify, release, _, _) = cluster.leader().counters.snapshot();
        // Observe the explicit reopen, independently of automatic lease expiration.
        assert_eq!(releases_at_abort.load(Ordering::SeqCst), 0);
        assert_eq!((begin, verify, release), (1, verify_count, 1));

        for nid in [peer, cluster.healthy_follower_id] {
            assert_eq!(
                cluster.recorded_phases(nid),
                vec![
                    ProbeCapabilitiesV2,
                    ReserveV2,
                    FreezeV2,
                    HintsChunkV2,
                    CaptureV2,
                    CheckV2,
                    ReleaseV2,
                    AbortV2,
                ],
                "node-{nid} must abort before FinalizeV2"
            );
        }
        for node in cluster.nodes.values() {
            let product = node.runtime.product().unwrap();
            {
                let v2 = product.backup_v2.lock();
                assert!(v2.coordinator_jobs.is_empty());
                assert!(v2.node_sessions.is_empty());
            }
            assert!(!node.dir.join(BACKUPS_V2_DIR_NAME).join(cut_id).exists());
            assert!(product.maintenance_gate.try_enter_step().is_some());
        }
        assert!(cluster
            .leader()
            .control
            .voter
            .try_acquire_proposal_permit()
            .is_ok());
        cluster.assert_write_paths_available(first).await;
    }

    // Reusing the cut ID needs all original directory owners and freezes gone.
    cluster.set_compat_mode(BackupPeerMode::HealthyV2);
    let (result, warnings) = cluster.observe_start_cut(cut_id, 15_000).await;
    let recovered = result.unwrap();
    assert!(warnings.is_empty());
    assert_eq!(recovered["state"], "complete");
    assert_eq!(recovered["receipt"]["nodes"].as_array().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc37_cancelled_cut_aborts_only_before_registration() {
    use RecordedBackupPhase::*;

    let mut cluster = LoopbackBackupCluster::start().await;
    let cut_id = "cut-forwarded-cancel";
    let leader = cluster.leader_id;
    let gateway = cluster.leader().rpc.with_id(peer_rpc::GATEWAY_SENDER_ID);
    let phases = [
        ProbeCapabilitiesV2,
        ReserveV2,
        FreezeV2,
        HintsChunkV2,
        CaptureV2,
        CheckV2,
        ReleaseV2,
        FinalizeV2,
    ];
    for after in [ReserveV2, CaptureV2, ReleaseV2, FinalizeV2] {
        cluster.reset_observations();
        let (finished, result) = std::sync::mpsc::channel();
        let cut = Arc::new(CancelCut {
            after: after.clone(),
            cancel: AtomicBool::new(false),
            stream: Mutex::new(None),
            finished,
        });
        for id in [leader, cluster.compat_peer_id] {
            cluster
                .backup_modes
                .lock()
                .insert(id, BackupPeerMode::CancelCut(Arc::clone(&cut)));
        }
        let client = gateway.clone();
        let (worker_error, warnings) = tokio::task::spawn_blocking(move || {
            let request = BackupRpcRequest::CoordinateCutV2 {
                cut_id: Some(cut_id.to_owned()),
                wait_ms: Some(15_000),
            };
            let err = client
                .call_with_cancel::<_, BackupRpcReply>(
                    leader,
                    peer_rpc::BACKUP_SNAPSHOT,
                    &request,
                    Some(&cut.cancel),
                )
                .expect_err("gateway abandoned the stream");
            assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
            let (reply, warnings) = result.recv_timeout(Duration::from_secs(10)).unwrap();
            let error = peer_rpc::decode_reply::<BackupRpcReply>(&reply.unwrap()).unwrap_err();
            (error, warnings)
        })
        .await
        .unwrap();
        assert_eq!(worker_error.to_string(), "peer RPC deadline exceeded");
        assert_eq!(warnings.len(), 1);
        let warning = &warnings[0];
        assert_eq!(warning["failure"], "outer_cancelled");
        assert!(warning.get("target_node").is_none());
        assert!(warning["stage_ms"].is_u64());
        let registered = after == FinalizeV2;
        assert_eq!(
            warning["registration"],
            if registered { "after" } else { "before" }
        );
        assert_eq!(warning["cleanup_ms"].is_u64(), !registered);
        let stage = match after {
            ReserveV2 => "ReserveV2",
            CaptureV2 => "CaptureV2",
            ReleaseV2 => "register",
            FinalizeV2 => "FinalizeV2",
            _ => unreachable!(),
        };
        assert_eq!(warning["stage"], stage);
        assert_eq!(
            cluster.recorded_backup_rpcs(leader),
            vec![RecordedBackupRpc {
                sender: peer_rpc::GATEWAY_SENDER_ID,
                phase: CoordinateCutV2,
            }]
        );

        let last = phases.iter().position(|p| *p == after).unwrap();
        let mut expected = phases[..=last].to_vec();
        if after == CaptureV2 {
            expected.push(ReleaseV2);
        }
        if after != FinalizeV2 {
            expected.push(AbortV2);
        }
        for id in [cluster.compat_peer_id, cluster.healthy_follower_id] {
            assert_eq!(
                cluster.recorded_phases(id),
                expected,
                "node-{id} after {after:?}"
            );
        }
        let (begin, verify, release, _, _) = cluster.leader().counters.snapshot();
        assert_eq!(begin, usize::from(after != ReserveV2));
        assert_eq!(release, begin);
        assert_eq!(verify, usize::from(matches!(after, ReleaseV2 | FinalizeV2)));
        if after != FinalizeV2 {
            for node in cluster.nodes.values() {
                let product = node.runtime.product().unwrap();
                assert!(product.backup_v2.lock().coordinator_jobs.is_empty());
                assert!(product.backup_v2.lock().node_sessions.is_empty());
                assert!(!node.dir.join(BACKUPS_V2_DIR_NAME).join(cut_id).exists());
                assert!(product.maintenance_gate.try_enter_step().is_some());
            }
            cluster.assert_write_paths_available("cancelled_cut").await;
        }
    }

    // The same ID was reused successfully. Only the final, registered attempt
    // may survive cancellation, and it still needs every node's Finalize proof.
    let runtime = Arc::clone(&cluster.leader().runtime);
    let attempt = {
        let v2 = runtime.product().unwrap().backup_v2.lock();
        assert_eq!(v2.coordinator_jobs.len(), 1);
        let job = v2.coordinator_jobs.values().next().unwrap();
        assert_eq!(job.cut_id, cut_id);
        assert!(matches!(job.outcome, CoordinatorJobOutcome::Pending));
        job.attempt.clone()
    };
    let status = tokio::task::spawn_blocking(move || {
        poll_finalization_v2(None, None, || {
            runtime.poll_online_backup_cut_v2(attempt.clone())
        })
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(status["state"], "complete");
    assert_eq!(status["receipt"]["nodes"].as_array().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v2_storage_node_rejects_legacy_v1_rpc37_phases_without_freezing_writes() {
    let mut cluster = LoopbackBackupCluster::start().await;
    cluster
        .assert_write_paths_available("before_v1_inbound")
        .await;
    cluster.reset_observations();

    let target_id = cluster.healthy_follower_id;
    let legacy_requests = [
        BackupRpcRequest::Prepare,
        BackupRpcRequest::FreezePrimary {
            cut_id: "legacy-v1-cut".to_owned(),
            lease_ms: 5_000,
        },
        BackupRpcRequest::CaptureSnapshot {
            cut_id: "legacy-v1-cut".to_owned(),
            primary_commits: Vec::new(),
        },
        BackupRpcRequest::UnfreezePrimary {
            cut_id: "legacy-v1-cut".to_owned(),
        },
        BackupRpcRequest::CleanupSnapshot {
            cut_id: "legacy-v1-cut".to_owned(),
        },
    ];

    for req in legacy_requests {
        let rpc = cluster.leader().rpc.clone();
        let err = tokio::task::spawn_blocking(move || {
            rpc.call::<_, BackupRpcReply>(target_id, peer_rpc::BACKUP_SNAPSHOT, &req)
        })
        .await
        .expect("join legacy V1 RPC call")
        .expect_err("V2 node must reject every legacy V1 RPC 37 phase");
        assert!(
            err.to_string()
                .contains("legacy backup V1 RPC 37 phase is disabled on V2 nodes"),
            "unexpected legacy V1 rejection error: {err}"
        );
    }

    assert_eq!(
        cluster.recorded_phases(target_id),
        vec![
            RecordedBackupPhase::Prepare,
            RecordedBackupPhase::FreezePrimary,
            RecordedBackupPhase::CaptureSnapshot,
            RecordedBackupPhase::UnfreezePrimary,
            RecordedBackupPhase::CleanupSnapshot,
        ]
    );

    let target = cluster.healthy_follower();
    assert!(!target.dir.join(BACKUPS_V1_DIR_NAME).exists());
    assert!(!target.dir.join(BACKUPS_V2_DIR_NAME).exists());
    assert!(target
        .runtime
        .product()
        .expect("product runtime")
        .backup_v2
        .lock()
        .node_sessions
        .is_empty());
    assert!(target
        .runtime
        .product()
        .expect("product runtime")
        .maintenance_gate
        .try_enter_step()
        .is_some());

    cluster
        .assert_write_paths_available("after_v1_inbound")
        .await;
}

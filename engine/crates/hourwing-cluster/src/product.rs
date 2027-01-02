// SPDX-License-Identifier: Apache-2.0
//! A storage process runs a Raft voter or learner and one local tablet pool.

use crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS;
use crate::control_plane::socket::{publish, GatewayControlPlane, SocketControlPlane};
use crate::http_server::{
    client_listener_addrs, serve_cluster_http, serve_cluster_http_with_handoff,
};
use crate::peer_addr::{PeerAddr, PeerAddrAllowlist, BIND_PATIENCE};
use crate::peer_rpc::{self, PeerRpc};
use crate::peer_tls::{PeerIdentity, PeerTls};
use crate::runtime::product::{
    cardinality::{CardinalityConfig, PrimaryCardinality},
    ProductRuntime,
};
use crate::runtime::{
    build_uniform_shared_specs, ClusterRuntime, ClusterRuntimeConfig, SystemMonoClock,
};
use crate::types::{
    InitialTabletSpec, NodeRole, SelfMonitoringConfig, DEFAULT_SELF_MONITORING_INTERVAL_MS,
};
use hourwing_faultfs::{Fs, RealFs};
use hourwing_router::{RouteKey, ScopePlacement};
use hourwing_tablet_contract::{Clock, NodeId};
use hourwing_tablet_store::{parse_retention_duration_ms, OnlineMaintenance};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use crate::peer_tls::{
    create_peer_certificates, create_peer_certificates_for_nodes, inspect_peer_tls_fingerprints,
    revoke_peer_certificate, verify_isolated_restore_tls_dir, PeerTlsClusterFingerprints,
    PeerTlsFingerprints, RevokedCertificate,
};

mod auth_config;
mod expansion;
pub mod managed;
use expansion::PeerExpansion;

pub(crate) const VOTERS: [u64; 3] = [1, 2, 3];
pub(crate) const MAX_STORAGE_NODES: usize = 6;

/// Raft voters of a cluster whose manifest lists `peers` genesis nodes. In single-node mode node 1
/// is the only voter and keeps the only replica of every tablet.
pub(crate) fn genesis_voters(peers: usize) -> &'static [u64] {
    if peers == 1 {
        &VOTERS[..1]
    } else {
        &VOTERS
    }
}

const PAGE_TRIM_INTERVAL: Duration = Duration::from_millis(80);

// Each sweep visits only a bounded number of immutable runs. When the
// mappings dwarf the resident allowance, sampling at a fixed interval
// leaves cold pages pinned through many write batches. Check pressure
// more frequently. The worker still skips a sweep below its touch limit.
fn trim_interval(mapped: u64, label_bytes: usize) -> Duration {
    let factor = mapped.div_ceil(label_bytes.max(1) as u64).clamp(1, 8);
    PAGE_TRIM_INTERVAL / factor as u32
}

// A checkpoint already occupied this worker for part or all of the interval.
// Coalesce missed ticks into one check. A trim-only turn always waits again.
fn next_trim_delay(interval: Duration, checkpoint_elapsed: Option<Duration>) -> Duration {
    interval.saturating_sub(checkpoint_elapsed.unwrap_or_default())
}

/// Keep the three-node disk layout. Larger clusters rotate backups across two
/// successors to share failover load while bounding replication fanout per primary.
fn product_specs(nodes: usize, tablets: u16) -> Result<Vec<InitialTabletSpec>, String> {
    let mut specs = build_uniform_shared_specs(nodes, tablets)?;
    if nodes > VOTERS.len() {
        for (index, spec) in specs.iter_mut().enumerate() {
            let offset = 1 + (index / nodes) % 2;
            spec.secondary = Some(NodeId(((index + offset) % nodes + 1) as u64));
        }
    }
    Ok(specs)
}

const MIN_SELF_MONITORING_INTERVAL_MS: u64 = 500;
/// A stopping Raft leader waits at most this long for another voter to take over.
const LEADERSHIP_HANDOFF: Duration = Duration::from_secs(2);

/// Options controlling node role, retention policy, built-in self-monitoring and anonymous access.
#[derive(Clone, Debug, Default)]
pub struct ProductOpenOptions {
    pub memory: crate::memory::MemoryBudget,
    pub role: NodeRole,
    pub retention_override_ms: Option<u64>,
    pub self_monitoring_override: Option<bool>,
    pub self_monitoring_interval_ms: Option<u64>,
    /// Serves the relaxed tenant policy on a client listener outside loopback.
    pub allow_anonymous: bool,
    /// Local peer RPC socket of a storage node, when it differs from the node's manifest
    /// address: the unspecified address in a Kubernetes pod, whose DNS name can resolve to the
    /// pod's previous IP for a while after it is replaced. Peers still dial the manifest address.
    pub peer_listen: Option<SocketAddr>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    cluster: String,
    peers: BTreeMap<u64, PeerAddr>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    join_peers: BTreeMap<u64, PeerAddr>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    peer_allowed_cidrs: Vec<String>,
    tablets: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cardinality_quotas: Option<CardinalityConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    require_route_key: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    auth_tokens_file: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    route_key_shared_k: BTreeMap<String, u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention_period: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    self_monitoring: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    self_monitoring_interval: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dead_node_delay: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    disk_high_watermark_percent: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    disk_critical_watermark_percent: Option<u8>,
}

// Disks written with a shared peer key also store `key_hash`; it is ignored, so they reopen
// unchanged once the cluster has TLS identities.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct DiskIdentity {
    format: u32,
    node: u64,
    manifest: Manifest,
}

pub struct ProductNode {
    rpc: PeerRpc,
    peer_listen: Option<SocketAddr>,
    expansion: PeerExpansion,
    control: Arc<SocketControlPlane>,
    runtime: Arc<ClusterRuntime>,
    specs: Vec<InitialTabletSpec>,
    genesis_pending_path: Option<PathBuf>,
}

struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl ProductNode {
    /// Open a node on its own disk with the peer TLS identity in `tls_dir` (`ca.pem`, `cert.pem`,
    /// `key.pem`). Bootstrapping a new directory requires an explicit flag.
    pub fn open(
        dir: PathBuf,
        manifest: &Path,
        tls_dir: &Path,
        node: u64,
        bootstrap: bool,
    ) -> Result<Self, String> {
        Self::open_with_retention(dir, manifest, tls_dir, node, bootstrap, None)
    }

    /// Open a node with an optional CLI retention override (`retention_override_ms`), which takes
    /// precedence over the manifest's `retention_period` field. Retention can change across restarts
    /// without altering the persisted cluster identity.
    pub fn open_with_retention(
        dir: PathBuf,
        manifest: &Path,
        tls_dir: &Path,
        node: u64,
        bootstrap: bool,
        retention_override_ms: Option<u64>,
    ) -> Result<Self, String> {
        Self::open_with_options(
            dir,
            manifest,
            tls_dir,
            node,
            bootstrap,
            ProductOpenOptions {
                retention_override_ms,
                ..ProductOpenOptions::default()
            },
        )
    }

    /// Open a storage-capable node (`NodeRole::All` or `NodeRole::Storage`) with full operational
    /// options (`role`, `retention_override_ms`, `self_monitoring`).
    pub fn open_with_options(
        dir: PathBuf,
        manifest: &Path,
        tls_dir: &Path,
        node: u64,
        bootstrap: bool,
        options: ProductOpenOptions,
    ) -> Result<Self, String> {
        if !options.role.has_storage() {
            return Err(
                "ProductNode::open_with_options requires --role=all or --role=storage; use GatewayNode::open for --role=gateway".into(),
            );
        }
        let manifest_path = manifest;
        let ParsedManifest {
            manifest,
            join_peers,
            peer_allowlist,
            cardinality,
            auth_policy,
            retention_period_ms,
            self_monitoring,
            dead_node_delay_ns,
            disk_watermarks,
        } = load_and_validate_manifest(manifest, Some(node), &options)?;
        if let Some(local) = options.peer_listen {
            if local.port() == 0
                || !(local.ip().is_unspecified() || peer_allowlist.allows(local.ip()))
            {
                return Err(format!("--peer-listen {local} must be an unspecified, private, loopback, or allowed CIDR address with a port"));
            }
        }
        if manifest.peers.len() == 1 {
            tracing::warn!("single-node mode keeps one replica of every tablet: a write is acknowledged after one local fdatasync, losing this disk loses acknowledged writes, and this node can never join or become a cluster");
        }
        let peer_ids: Vec<u64> = manifest
            .peers
            .keys()
            .chain(join_peers.keys())
            .copied()
            .collect();
        let tls = PeerTls::load(tls_dir, PeerIdentity::Node(node), &peer_ids)?;

        if bootstrap {
            std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        }
        let dir = std::fs::canonicalize(&dir).map_err(|e| format!("open node directory: {e}"))?;
        let fs = RealFs::default();
        let lock = Arc::new(
            fs.lock_exclusive(&dir.join("tablet-process.lock"))
                .map_err(|e| format!("lock {}: {e}", dir.display()))?,
        );
        let identity = DiskIdentity {
            format: 1,
            node,
            manifest,
        };
        let identity_path = dir.join("tablet-identity.json");
        let state_path = dir.join("raft-state.json");
        let enrolled_path = dir.join("tablet-enrolled");
        let genesis_pending_marker = dir.join("tablet-genesis-pending");
        let enrolled = enrolled_path.try_exists().map_err(|e| e.to_string())?;
        match std::fs::read(&identity_path) {
            Ok(bytes) => {
                let stored: DiskIdentity =
                    serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
                if stored != identity {
                    return Err("node identity or topology differs from the existing disk".into());
                }
            }
            Err(e) if bootstrap && !enrolled && e.kind() == io::ErrorKind::NotFound => {
                for entry in std::fs::read_dir(&dir).map_err(|e| e.to_string())? {
                    let entry = entry.map_err(|e| e.to_string())?;
                    if entry.file_name() != "tablet-process.lock"
                        && entry.file_name() != "tablet-identity.tmp"
                    {
                        return Err("initial tablet node directory must be empty".into());
                    }
                }
                publish(
                    &identity_path,
                    &fs,
                    &serde_json::to_vec(&identity).map_err(|e| e.to_string())?,
                )
                .map_err(|e| e.to_string())?;
            }
            Err(e) => {
                return Err(format!(
                    "read node identity (first boot requires --tablet-bootstrap): {e}"
                ))
            }
        }

        if !enrolled && !bootstrap {
            return Err("initial tablet enrollment requires --tablet-bootstrap".into());
        }
        let cluster_name = identity.manifest.cluster.clone();
        let expansion = PeerExpansion::new(
            manifest_path,
            &identity.manifest,
            Some(&dir),
            peer_allowlist.clone(),
        );
        let rpc = PeerRpc::new_with_allowlist(
            node,
            Arc::new(identity.manifest.peers),
            tls,
            peer_allowlist,
        );
        expansion.install(&rpc, &join_peers)?;
        let specs = product_specs(rpc.peers.len(), identity.manifest.tablets)?;
        let clock = Arc::new(SystemMonoClock::new());
        let local_disk = crate::control_plane::disk_watermarks::LocalDiskState::new(
            dir.clone(),
            disk_watermarks,
        );
        let control = SocketControlPlane::open(
            rpc.clone(),
            clock.clone(),
            state_path,
            enrolled,
            identity.manifest.route_key_shared_k,
            dead_node_delay_ns,
            local_disk.clone(),
        )?;
        let mut cfg = ClusterRuntimeConfig::new(dir);
        cfg.memory = options.memory;
        cfg.pool_config.label_cache_bytes = Some(cfg.memory.label_bytes());
        cfg.pool_config.page_cache_bytes = cfg.memory.page_bytes();
        cfg.auth_policy = auth_policy;
        cfg.allow_anonymous = options.allow_anonymous;
        cfg.node_count = peer_ids.len();
        cfg.tablet_count = identity.manifest.tablets;
        // Keep production rotation and reclaim from being dominated by tiny simulator segments.
        cfg.pool_config.max_wal_segment_bytes = 32 * 1024 * 1024;
        cfg.pool_config.retention_period_ms = retention_period_ms;
        cfg.self_monitoring = self_monitoring;
        let generation = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let boot_generation = format!("{}-{generation}", std::process::id());
        let mut cardinality = PrimaryCardinality::new(
            cfg.quota_limits,
            cardinality,
            enrolled.then(|| clock.now_millis()),
        );
        cardinality.set_boot_id(boot_generation.clone());
        let control_for_status = control.clone();
        let control_for_admin = control.clone();
        let control_for_draining = control.clone();
        let control_for_begin = control.clone();
        let control_for_verify = control.clone();
        let control_for_release = control.clone();
        let control_for_wait = control.clone();
        let control_for_inspect = control.clone();
        let control_for_image = control.clone();
        let control_for_leader = control.clone();
        let backup_control = Arc::new(crate::runtime::product::BackupControlCallbacks {
            begin_barrier: Box::new(move |owner, lease| {
                control_for_begin.begin_backup_barrier(owner, lease)
            }),
            verify_barrier: Box::new(move |owner, term, l| {
                control_for_verify.verify_backup_barrier(owner, term, l)
            }),
            release_barrier: Box::new(move |owner| {
                control_for_release.release_backup_barrier(owner)
            }),
            wait_applied_log: Box::new(move |target, deadline| {
                control_for_wait.wait_applied_log(target, deadline)
            }),
            local_inspection: Box::new(move |cluster_name, tablets, genesis_peers| {
                control_for_inspect.local_backup_inspection(cluster_name, tablets, genesis_peers)
            }),
            durable_raft_image: Box::new(move || control_for_image.durable_raft_image_for_backup()),
            current_leader: Box::new(move || control_for_leader.current_leader()),
        });
        let runtime = ClusterRuntime::open_product(
            cfg,
            options.role,
            control.clone(),
            clock,
            ProductRuntime {
                cluster_name,
                rpc: rpc.clone(),
                generation: boot_generation,
                writes: Default::default(),
                fanout: Default::default(),
                scheduler: crate::runtime::product::scheduler::StorageScheduler::new(
                    options.memory.read_slots(),
                ),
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
                local_draining: Some(Arc::new(move || control_for_draining.is_local_draining())),
                node_admin: Some(Arc::new(move |req| control_for_admin.node_admin(req))),
                raft_status: Some(Arc::new(move || control_for_status.status())),
                _dir_lock: Some(lock.clone()),
            },
            &specs,
            enrolled,
        )?;
        let runtime_for_meta = Arc::downgrade(&runtime);
        control.set_metadata_reconcile_hook(Arc::new(
            move |active_founding, remaining_founding, removing_node| {
                let Some(rt) = runtime_for_meta.upgrade() else {
                    return Err(crate::types::ControlPlaneError::QuorumUnavailable(
                        "storage runtime unavailable for pre-removal metadata reconciliation"
                            .into(),
                    ));
                };
                rt.reconcile_founding_metadata_before_removal(
                    active_founding,
                    remaining_founding,
                    removing_node,
                )
            },
        ));
        if !enrolled {
            if node == 1 {
                publish(&genesis_pending_marker, &fs, b"pending\n").map_err(|e| e.to_string())?;
            }
            publish(&enrolled_path, &fs, b"hourwing-tablet-v1\n").map_err(|e| e.to_string())?;
        }
        let genesis_pending_path = if node == 1
            && genesis_pending_marker
                .try_exists()
                .map_err(|e| e.to_string())?
        {
            Some(genesis_pending_marker)
        } else {
            None
        };
        Ok(Self {
            rpc,
            peer_listen: options.peer_listen,
            expansion,
            control,
            runtime,
            specs,
            genesis_pending_path,
        })
    }

    #[inline]
    pub fn runtime(&self) -> &Arc<ClusterRuntime> {
        &self.runtime
    }

    #[cfg(test)]
    pub(crate) fn voter_for_test(&self) -> &crate::control_plane::OpenRaftVoterHandle {
        &self.control.voter
    }

    pub async fn serve(&self, listen: &str) -> Result<(), String> {
        self.serve_with_maintenance(listen, ClusterRuntime::product_maintenance_step)
            .await
    }

    pub(crate) async fn ensure_genesis_initialized(&self) -> Result<(), String> {
        // Older enrolled disks have no pending marker. Raft's persistent state
        // is authoritative; only uninitialized node 1 can perform genesis.
        self.control.initialize_genesis_voter().await?;
        if let Some(marker) = &self.genesis_pending_path {
            match std::fs::remove_file(marker) {
                Ok(()) => {
                    if let Some(parent) = marker.parent() {
                        RealFs::default()
                            .sync_dir(parent)
                            .map_err(|e| format!("sync genesis marker directory: {e}"))?;
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(format!("clear genesis-pending marker: {err}")),
            }
        }
        Ok(())
    }

    async fn serve_with_maintenance(
        &self,
        listen: &str,
        step: impl Fn(&ClusterRuntime, &mut OnlineMaintenance) + Send + Sync + 'static,
    ) -> Result<(), String> {
        // Refuse a client listener the auth policy may not serve before genesis or peer RPC.
        client_listener_addrs(&self.runtime, listen).await?;
        let addr = self.rpc.addresses()[&self.rpc.id].clone();
        let listener = match self.peer_listen {
            Some(local) => tokio::net::TcpListener::bind(local)
                .await
                .map_err(|e| format!("bind tablet RPC {local}: {e}"))?,
            None => addr
                .bind_with(BIND_PATIENCE, self.rpc.allowlist())
                .await
                .map_err(|e| format!("bind tablet RPC {addr}: {e}"))?,
        };
        let local = listener.local_addr().map_err(|e| e.to_string())?;
        self.ensure_genesis_initialized().await?;
        let expansion = self.expansion.clone();
        let control = self.control.clone();
        let runtime = self.runtime.clone();
        let memory = runtime.config().memory;
        let server = tokio::spawn(self.rpc.clone().serve_budgeted(
            listener,
            memory.read_slots(),
            memory.query_bytes(),
            move |peer, method, body| {
                let control = control.clone();
                let runtime = runtime.clone();
                let expansion = expansion.clone();
                async move {
                    if peer_rpc::is_raft_method(method) {
                        return control
                            .receive_raft(peer, method, &body)
                            .await
                            .map(bytes::Bytes::from);
                    }
                    if method == peer_rpc::PRIMARY_WRITE {
                        return runtime
                            .receive_primary_rpc(body)
                            .await
                            .map(bytes::Bytes::from);
                    }
                    let Ok(scheduler) = runtime.product_scheduler() else {
                        return Err("product storage scheduler unavailable".into());
                    };
                    match method {
                        peer_rpc::ROUTING
                        | peer_rpc::ENSURE_ROUTE
                        | peer_rpc::HEARTBEAT
                        | peer_rpc::DEPART
                        | peer_rpc::COVERAGE
                        | peer_rpc::PRESENCE
                        | peer_rpc::NODE_ADMIN => scheduler
                            .run_control(move || {
                                control
                                    .receive_control(peer, method, &body)
                                    .map(bytes::Bytes::from)
                            })
                            .await?,
                        peer_rpc::EXPANSION_PROBE => scheduler
                            .run_control(move || {
                                expansion
                                    .probe(&control, &runtime, peer, &body)
                                    .map(bytes::Bytes::from)
                            })
                            .await?,
                        peer_rpc::STATUS => scheduler
                            .run_control(move || {
                                if let Some(reply) = control.data_status(peer, &body) {
                                    return peer_rpc::reply(Ok(reply)).map(bytes::Bytes::from).map_err(|e| e.to_string());
                                }
                                #[derive(Default, serde::Deserialize)]
                                struct StatusRequest {
                                    #[serde(default)]
                                    include_routing_snapshot: bool,
                                }
                                let include_routing = serde_json::from_slice::<StatusRequest>(&body)
                                    .map(|req| req.include_routing_snapshot)
                                    .unwrap_or(false);
                                let payload = if include_routing {
                                    let (raft_status, routing) = control.status_with_leader_routing();
                                    let mut obj = serde_json::json!({
                                        "raft": raft_status,
                                        "storage": runtime.product_storage_status(),
                                        "topology": expansion.status_topology(control.peer_rpc()),
                                    });
                                    if let Some((routing_state, applied_log_id)) = routing {
                                        obj["routing_state"] = serde_json::json!(routing_state);
                                        obj["routing_applied_log_id"] =
                                            serde_json::json!(applied_log_id);
                                    }
                                    obj
                                } else {
                                    serde_json::json!({
                                        "raft": control.status(),
                                        "storage": runtime.product_storage_status(),
                                        "topology": expansion.status_topology(control.peer_rpc()),
                                    })
                                };
                                peer_rpc::reply(Ok(payload))
                                    .map(bytes::Bytes::from)
                                    .map_err(|e| e.to_string())
                            })
                            .await?,
                        peer_rpc::CARDINALITY_STATUS => {
                            let cancel = body.cancel();
                            let deadline = std::time::Instant::now() + Duration::from_secs(4);
                            let cancel_for_work = cancel.clone();
                            scheduler
                                .run_governance(cancel, Some(deadline), move || {
                                    let parsed: Result<
                                        crate::runtime::product::cardinality::governance::CardinalityStatusRpcRequest,
                                        String,
                                    > = crate::control_plane::socket::parse(&body);
                                    let resp = parsed.and_then(|req| {
                                        runtime.local_cardinality_governance_with_cancel(
                                            req,
                                            cancel_for_work.as_deref(),
                                            Some(deadline),
                                        )
                                    });
                                    peer_rpc::reply(resp)
                                        .map(bytes::Bytes::from)
                                        .map_err(|e| e.to_string())
                                })
                                .await?
                        }
                        peer_rpc::BACKUP_SNAPSHOT => scheduler
                            .run_backup(move || {
                                runtime
                                    .handle_backup_snapshot_rpc(peer, &body)
                                    .map(bytes::Bytes::from)
                            })
                            .await?,
                        peer_rpc::QUOTA_SCHEDULE => scheduler
                            .run_control(move || {
                                runtime
                                    .handle_quota_schedule_rpc(&control, peer, &body)
                                    .map(bytes::Bytes::from)
                            })
                            .await?,
                        peer_rpc::REPLICATE | peer_rpc::VERIFY => scheduler
                            .run_replication(move || {
                                runtime.product_rpc_response(peer, method, &body)
                            })
                            .await?,
                        peer_rpc::VERIFY_BATCH => {
                            let cancel = body.cancel();
                            if cancel.as_deref().is_some_and(peer_rpc::StreamCancel::is_cancelled) {
                                runtime.record_storage_read_cancelled_pre_dispatch();
                                return Err("query cancelled".to_owned());
                            }
                            scheduler
                                .run_replication(move || {
                                    if cancel
                                        .as_deref()
                                        .is_some_and(peer_rpc::StreamCancel::is_cancelled)
                                    {
                                        runtime.record_storage_read_cancelled_pre_dispatch();
                                        return Err("query cancelled".to_owned());
                                    }
                                    runtime.product_rpc_response_with_cancel(
                                        peer,
                                        method,
                                        &body,
                                        cancel.as_deref(),
                                    )
                                })
                                .await?
                        }
                        peer_rpc::ENROLL => scheduler
                            .run_maintenance(move || {
                                runtime
                                    .receive_enroll(&control, &body)
                                    .map(bytes::Bytes::from)
                            })
                            .await?,
                        peer_rpc::BACKFILL => scheduler
                            .run_maintenance(move || {
                                runtime.receive_backfill(&body).map(bytes::Bytes::from)
                            })
                            .await?,
                        peer_rpc::METADATA_WRITE => scheduler
                            .run_wal_decode(move || {
                                runtime.product_rpc_response(peer, method, &body)
                            })
                            .await?,
                        peer_rpc::READ => {
                            let cancel = body.cancel();
                            if cancel.as_ref().is_some_and(|flag| flag.is_cancelled()) {
                                runtime.record_storage_read_cancelled_pre_dispatch();
                                return Err("query cancelled".to_owned());
                            }
                            let req: crate::runtime::product::ReadRequest =
                                crate::control_plane::socket::parse(&body)?;
                            let scope = req.primary_scope();
                            let rt = Arc::clone(&runtime);
                            match scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    let _body = body;
                                    rt.product_read_response_with_cancel(
                                        peer,
                                        req,
                                        cancel.as_deref(),
                                    )
                                })
                                .await
                            {
                                Ok(reply) => reply,
                                Err(err) if err == "query cancelled" => {
                                    runtime.record_storage_read_cancelled_pre_dispatch();
                                    Err(err)
                                }
                                Err(err) => Err(err),
                            }
                        }
                        peer_rpc::READ_BATCH => {
                            let cancel = body.cancel();
                            if cancel.as_ref().is_some_and(|flag| flag.is_cancelled()) {
                                runtime.record_storage_read_cancelled_pre_dispatch();
                                return Err("query cancelled".to_owned());
                            }
                            let req: crate::runtime::product::ReadBatchRequest =
                                crate::control_plane::socket::parse(&body)?;
                            let scope = req.primary_scope();
                            let rt = Arc::clone(&runtime);
                            match scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    let _body = body;
                                    rt.product_read_batch_response_with_cancel(
                                        peer,
                                        req,
                                        cancel.as_deref(),
                                    )
                                })
                                .await
                            {
                                Ok(reply) => reply,
                                Err(err) if err == "query cancelled" => {
                                    runtime.record_storage_read_cancelled_pre_dispatch();
                                    Err(err)
                                }
                                Err(err) => Err(err),
                            }
                        }
                        _ => {
                            let scope =
                                crate::runtime::product::scheduler::extract_read_scope(
                                    method, &body,
                                );
                            let cancel = body.cancel();
                            let rt = Arc::clone(&runtime);
                            match scheduler
                                .run_read_with_cancel(scope, cancel.clone(), move || {
                                    rt.product_rpc_response_with_cancel(
                                        peer,
                                        method,
                                        &body,
                                        cancel.as_deref(),
                                    )
                                })
                                .await
                            {
                                Ok(reply) => reply,
                                Err(err) if err == "query cancelled" => {
                                    runtime.record_storage_read_cancelled_pre_dispatch();
                                    Err(err)
                                }
                                Err(err) => Err(err),
                            }
                        }
                    }
                }
            },
        ));
        let _abort_server = AbortOnDrop(server.abort_handle());
        let _watch = self.expansion.watch(
            self.rpc.clone(),
            Some((self.control.clone(), self.runtime.clone())),
        );
        tracing::info!(
            node = self.rpc.id,
            role = self.runtime.node_role().as_str(),
            pid = std::process::id(),
            rpc = %addr,
            rpc_listen = %local,
            dir = %self.runtime.cluster_dir().display(),
            "storage node serving"
        );
        let control = self.control.clone();
        let runtime = self.runtime.clone();
        let specs = Arc::new(self.specs.clone());
        let heartbeat = tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(1));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut leader = None;
            loop {
                tokio::select! {
                    _ = timer.tick() => {}
                    new = control.leader_change(leader) => {
                        leader = new;
                        timer.reset();
                    }
                }
                let presence = control.clone();
                let (control, runtime, specs) = (control.clone(), runtime.clone(), specs.clone());
                let heartbeat = async {
                    if let Ok(scheduler) = runtime.product_scheduler() {
                        let _ = scheduler
                            .run_control(move || {
                                control.bootstrap_catalog_if_needed(&specs);
                                runtime.product_heartbeat();
                            })
                            .await;
                    } else {
                        let _ = tokio::task::spawn_blocking(move || {
                            control.bootstrap_catalog_if_needed(&specs);
                            runtime.product_heartbeat();
                        })
                        .await;
                    }
                };
                let _ = tokio::join!(heartbeat, presence.announce_presence());
            }
        });
        let _abort_heartbeat = AbortOnDrop(heartbeat.abort_handle());
        let probe_control = self.control.clone();
        let probe_dir = self.runtime.cluster_dir().to_path_buf();
        let slow_disk_probe = tokio::spawn(async move {
            let mut probe = crate::control_plane::slow_disk::LocalSyncProbe::new(probe_dir);
            let poll_interval =
                Duration::from_millis(crate::control_plane::slow_disk::LOCAL_PROBE_POLL_MS);
            loop {
                tokio::time::sleep(poll_interval).await;
                let ctx = probe_control.local_sync_probe_context();
                if let Some(work) = probe.poll(ctx) {
                    let synced = match tokio::task::spawn_blocking(move || work.execute()).await {
                        Ok(outcome) => {
                            if let Err(err) = outcome.result {
                                tracing::warn!(
                                    error = %err,
                                    "slow-disk recovery probe sync failed"
                                );
                            }
                            outcome.synced
                        }
                        Err(err) => {
                            tracing::warn!(
                                error = %err,
                                "slow-disk recovery probe task failed"
                            );
                            false
                        }
                    };
                    probe.finish_probe(synced);
                }
            }
        });
        let _abort_slow_disk_probe = AbortOnDrop(slow_disk_probe.abort_handle());
        let (stop_reconcile, stopping) = tokio::sync::oneshot::channel();
        let reconcile = tokio::spawn(crate::runtime::product::repair::reconcile_loop(
            self.runtime.clone(),
            self.control.clone(),
            stopping,
        ));
        let (stop_planning, stopping) = tokio::sync::oneshot::channel();
        let planning = tokio::spawn(crate::runtime::product::repair::planning_loop(
            self.control.clone(),
            stopping,
        ));
        let (stop_backfill, stopping) = tokio::sync::oneshot::channel();
        let backfill = tokio::spawn(crate::runtime::product::repair::backfill_loop(
            self.runtime.clone(),
            self.control.clone(),
            stopping,
        ));
        // Dropping serve closes this sender. An active blocking step still retains the runtime.
        let (stop_maintenance, mut stopped) = tokio::sync::oneshot::channel();
        let runtime = self.runtime.clone();
        let step = Arc::new(step);
        let maintenance = tokio::spawn(async move {
            let mut worker = OnlineMaintenance::default();
            let mut checkpoint = tokio::time::Instant::now() + Duration::from_secs(1);
            let mut checkpoint_elapsed = None;
            loop {
                let interval = trim_interval(
                    hourwing_faultfs::PageFile::mapped_bytes(),
                    runtime.config().memory.label_bytes(),
                );
                let trim_delay = next_trim_delay(interval, checkpoint_elapsed.take());
                let run_checkpoint = tokio::select! {
                    biased;
                    _ = &mut stopped => return Ok::<(), String>(()),
                    _ = tokio::time::sleep_until(checkpoint) => true,
                    _ = tokio::time::sleep(trim_delay) => false,
                };
                if !run_checkpoint && !runtime.product_page_pressure() {
                    continue;
                }
                let started = std::time::Instant::now();
                let work_runtime = runtime.clone();
                let step = step.clone();
                worker = match match work_runtime.product_scheduler() {
                    Ok(scheduler) => {
                        scheduler
                            .run_maintenance(move || {
                                if work_runtime.product_page_pressure()
                                    || (run_checkpoint && work_runtime.product_has_idle_trim_work())
                                {
                                    work_runtime.product_trim_pages(&mut worker);
                                }
                                if run_checkpoint {
                                    step(&work_runtime, &mut worker);
                                }
                                worker
                            })
                            .await
                    }
                    Err(err) => Err(err.message),
                } {
                    Ok(worker) => worker,
                    Err(err) => {
                        let error = format!("tablet maintenance worker: {err}");
                        runtime.record_product_maintenance_failure(&error);
                        return Err(error);
                    }
                };
                if run_checkpoint {
                    let elapsed = started.elapsed();
                    checkpoint_elapsed = Some(elapsed);
                    checkpoint =
                        tokio::time::Instant::now() + runtime.product_maintenance_delay(elapsed);
                }
            }
        });
        let (stop_self_mon, self_mon_task) =
            spawn_self_monitoring_if_enabled(self.runtime.clone(), listen.to_owned());
        let control = self.control.clone();
        let runtime = self.runtime.clone();
        let serve = serve_cluster_http_with_handoff(self.runtime.clone(), listen, || async move {
            // Move this node's tablets first, while it still leads if it does, then leadership.
            let departure = runtime.depart(&control).await;
            tracing::info!(ms = departure.as_millis() as u64, "departure finished");
            control.await_primaries_installed(LEADERSHIP_HANDOFF).await;
            if let Some(leader) = control.hand_off_leadership(LEADERSHIP_HANDOFF).await {
                tracing::info!(successor = leader, "handed Raft leadership");
            }
        });
        // A control plane at a cluster version beyond this build applies nothing more, so the
        // process stops serving too, as after a crash, until a newer build starts on its disk.
        let result = tokio::select! {
            result = serve => result,
            reason = self.control.incompatible() => Err(reason),
        };
        if let Some(tx) = stop_self_mon {
            let _ = tx.send(());
        }
        if let Some(task) = self_mon_task {
            let _ = task.await;
        }
        let _ = stop_maintenance.send(());
        let _ = stop_reconcile.send(());
        let _ = stop_planning.send(());
        let _ = stop_backfill.send(());
        reconcile.await.map_err(|e| e.to_string())?;
        planning.await.map_err(|e| e.to_string())?;
        backfill.await.map_err(|e| e.to_string())?;
        heartbeat.abort();
        server.abort();
        let _ = heartbeat.await;
        let _ = server.await;
        // A blocking step cannot be cancelled. Join it before close releases the process lock.
        let maintained = maintenance.await.map_err(|err| err.to_string())?;
        result.and(maintained)
    }

    pub fn close(&self) -> Result<(), String> {
        self.runtime.close()
    }
}

/// Pure stateless compute/query gateway (`--role=gateway`).
///
/// Requires zero local disk, zero node ID, zero bootstrap, and zero Raft voter participation.
/// Routes all client writes, PromQL queries, discovery requests, and cluster status fanout
/// over mutually authenticated TLS `PeerRpc` directly to the storage cluster.
pub struct GatewayNode {
    cluster_name: String,
    expansion: PeerExpansion,
    rpc: PeerRpc,
    peer_count: usize,
    runtime: Arc<ClusterRuntime>,
}

impl GatewayNode {
    /// Opens a gateway with the shared gateway TLS identity in `tls_dir`.
    pub fn open(
        manifest_path: &Path,
        tls_dir: &Path,
        mut options: ProductOpenOptions,
    ) -> Result<Self, String> {
        options.role = NodeRole::Gateway;
        let ParsedManifest {
            manifest,
            join_peers,
            peer_allowlist,
            cardinality,
            auth_policy,
            retention_period_ms,
            self_monitoring,
            ..
        } = load_and_validate_manifest(manifest_path, None, &options)?;
        let peer_ids: Vec<u64> = manifest.peers.keys().copied().collect();
        let tls = PeerTls::load(tls_dir, PeerIdentity::Gateway, &peer_ids)?;
        let cluster_name = manifest.cluster.clone();
        let peer_count = manifest.peers.len();
        let expansion = PeerExpansion::new(manifest_path, &manifest, None, peer_allowlist.clone());
        let rpc = PeerRpc::new_with_allowlist(
            peer_rpc::GATEWAY_SENDER_ID,
            Arc::new(manifest.peers),
            tls,
            peer_allowlist,
        );
        expansion.install(&rpc, &join_peers)?;
        let specs = product_specs(peer_count, manifest.tablets)?;
        let clock = Arc::new(SystemMonoClock::new());
        let control = GatewayControlPlane::new(rpc.clone(), clock.clone());
        let control_for_admin = control.clone();
        let mut cfg = ClusterRuntimeConfig::new(PathBuf::new());
        cfg.memory = options.memory;
        cfg.auth_policy = auth_policy;
        cfg.allow_anonymous = options.allow_anonymous;
        cfg.node_count = peer_count;
        cfg.tablet_count = manifest.tablets;
        cfg.pool_config.retention_period_ms = retention_period_ms;
        cfg.self_monitoring = self_monitoring;
        let generation = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let cardinality = PrimaryCardinality::new(cfg.quota_limits, cardinality, None);
        let runtime = ClusterRuntime::open_gateway(
            cfg,
            control,
            clock,
            ProductRuntime {
                cluster_name: cluster_name.clone(),
                rpc: rpc.clone(),
                generation: format!("gw-{}-{generation}", std::process::id()),
                writes: Default::default(),
                fanout: Default::default(),
                scheduler: crate::runtime::product::scheduler::StorageScheduler::new(
                    options.memory.read_slots(),
                ),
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
                backup_control: None,
                local_disk: None,
                local_draining: None,
                node_admin: Some(Arc::new(move |req| control_for_admin.node_admin(req))),
                raft_status: None,
                _dir_lock: None,
            },
            &specs,
        )?;
        Ok(Self {
            cluster_name,
            expansion,
            rpc,
            peer_count,
            runtime,
        })
    }

    #[inline]
    pub fn runtime(&self) -> &Arc<ClusterRuntime> {
        &self.runtime
    }

    pub async fn serve(&self, listen: &str) -> Result<(), String> {
        client_listener_addrs(&self.runtime, listen).await?;
        let _watch = self.expansion.watch(self.rpc.clone(), None);
        tracing::info!(
            cluster = %self.cluster_name,
            peers = self.peer_count,
            pid = std::process::id(),
            "gateway serving"
        );
        let (stop_self_mon, self_mon_task) =
            spawn_self_monitoring_if_enabled(self.runtime.clone(), listen.to_owned());
        let result = serve_cluster_http(self.runtime.clone(), listen).await;
        if let Some(tx) = stop_self_mon {
            let _ = tx.send(());
        }
        if let Some(task) = self_mon_task {
            let _ = task.await;
        }
        result
    }

    pub fn close(&self) -> Result<(), String> {
        self.runtime.close()
    }
}

/// Spawns the optional built-in self-monitoring loop when `runtime.self_monitoring_config().enabled`
/// is true. Returns a stop channel and join handle for clean shutdown.
pub fn spawn_self_monitoring_if_enabled(
    runtime: Arc<ClusterRuntime>,
    instance: String,
) -> (
    Option<tokio::sync::oneshot::Sender<()>>,
    Option<tokio::task::JoinHandle<()>>,
) {
    let cfg = runtime.self_monitoring_config();
    if !cfg.enabled {
        return (None, None);
    }
    let interval = Duration::from_millis(cfg.interval_ms.max(MIN_SELF_MONITORING_INTERVAL_MS));
    let initial_delay = interval.min(Duration::from_secs(2));
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = &mut stop_rx => return,
            _ = tokio::time::sleep(initial_delay) => {}
        }
        loop {
            let rt = runtime.clone();
            let inst = instance.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = rt.emit_self_monitoring_sample(&inst);
            })
            .await;
            tokio::select! {
                biased;
                _ = &mut stop_rx => return,
                _ = tokio::time::sleep(interval) => {}
            }
        }
    });
    (Some(stop_tx), Some(handle))
}

struct ParsedManifest {
    manifest: Manifest,
    join_peers: BTreeMap<u64, PeerAddr>,
    peer_allowlist: Arc<PeerAddrAllowlist>,
    cardinality: CardinalityConfig,
    auth_policy: hourwing_router::AuthPolicy,
    retention_period_ms: Option<u64>,
    self_monitoring: SelfMonitoringConfig,
    dead_node_delay_ns: u64,
    disk_watermarks: crate::control_plane::DiskWatermarkConfig,
}

fn load_and_validate_manifest(
    manifest_path: &Path,
    required_node: Option<u64>,
    options: &ProductOpenOptions,
) -> Result<ParsedManifest, String> {
    let mut manifest: Manifest =
        serde_json::from_slice(&std::fs::read(manifest_path).map_err(|e| e.to_string())?)
            .map_err(|e| format!("parse tablet manifest: {e}"))?;
    // Operational policies (quotas, retention, self-monitoring) can change on restart
    // independently of persisted disk placement identity.
    let cardinality = manifest.cardinality_quotas.take().unwrap_or_default();
    cardinality.validate()?;
    let auth_policy = auth_config::load(
        manifest.require_route_key.take().unwrap_or(false),
        manifest.auth_tokens_file.take(),
        manifest_path,
    )?;
    let manifest_retention_ms = match manifest.retention_period.take() {
        Some(spec) => Some(parse_retention_duration_ms(&spec)?),
        None => None,
    };
    let retention_period_ms = options.retention_override_ms.or(manifest_retention_ms);
    if matches!(retention_period_ms, Some(0)) {
        return Err("retention_period_ms must be >= 1".into());
    }
    let manifest_sm_enabled = manifest.self_monitoring.take();
    let manifest_sm_interval_ms = match manifest.self_monitoring_interval.take() {
        Some(spec) => Some(parse_retention_duration_ms(&spec)?),
        None => None,
    };
    let sm_enabled = options
        .self_monitoring_override
        .or(manifest_sm_enabled)
        .unwrap_or(false);
    let sm_interval_ms = options
        .self_monitoring_interval_ms
        .or(manifest_sm_interval_ms)
        .unwrap_or(DEFAULT_SELF_MONITORING_INTERVAL_MS);
    if sm_interval_ms < MIN_SELF_MONITORING_INTERVAL_MS {
        return Err(format!(
            "self_monitoring_interval must be >= {MIN_SELF_MONITORING_INTERVAL_MS}ms"
        ));
    }
    let dead_node_delay_ns = match manifest.dead_node_delay.take() {
        Some(spec) => parse_retention_duration_ms(&spec)
            .map_err(|e| format!("dead_node_delay: {e}"))?
            .saturating_mul(1_000_000),
        None => DEFAULT_DEAD_NODE_DELAY_NS,
    };
    let disk_watermarks = crate::control_plane::DiskWatermarkConfig::from_options(
        manifest.disk_high_watermark_percent.take(),
        manifest.disk_critical_watermark_percent.take(),
    )?;
    for (key, &k) in &manifest.route_key_shared_k {
        RouteKey::parse_user_key(key)
            .map_err(|e| format!("invalid route_key_shared_k key: {e}"))?;
        ScopePlacement::Shared { k }
            .validate()
            .map_err(|e| format!("invalid route_key_shared_k value for {key}: {e}"))?;
    }
    let peer_allowed_cidrs = std::mem::take(&mut manifest.peer_allowed_cidrs);
    let peer_allowlist = Arc::new(PeerAddrAllowlist::from_manifest_and_process_env(
        &peer_allowed_cidrs,
    )?);
    let join_peers = std::mem::take(&mut manifest.join_peers);
    if manifest.peers.len() == 1 && !join_peers.is_empty() {
        return Err("a single-node manifest cannot list join_peers: single-node mode keeps one replica, and its data directory cannot grow into a cluster".into());
    }
    expansion::validate_additions(&manifest, &join_peers, &peer_allowlist)?;
    let peers = &manifest.peers;
    let node_ok =
        required_node.is_none_or(|n| peers.contains_key(&n) || join_peers.contains_key(&n));
    if manifest.cluster.trim().is_empty()
        || !(peers.len() == 1 || (VOTERS.len()..=MAX_STORAGE_NODES).contains(&peers.len()))
        || peers.keys().copied().ne(1..=peers.len() as u64)
        || !node_ok
        || peers.values().collect::<BTreeSet<_>>().len() != peers.len()
        || !peers
            .values()
            .all(|addr| addr.is_allowed_with(&peer_allowlist))
        || manifest.tablets < 2
        || (peers.len() > VOTERS.len() && usize::from(manifest.tablets) < peers.len())
        || !manifest.tablets.is_power_of_two()
        || manifest.tablets > 4096
    {
        return Err(format!("tablet manifest requires a name, one node (single-node mode) or 3..={MAX_STORAGE_NODES} consecutive nodes starting at 1 with distinct private/loopback/allowed-CIDR sockets or host names, and a power-of-two tablet count in 2..=4096 (at least one primary per node above 3 nodes)"));
    }
    Ok(ParsedManifest {
        manifest,
        join_peers,
        peer_allowlist,
        cardinality,
        auth_policy,
        retention_period_ms,
        self_monitoring: SelfMonitoringConfig {
            enabled: sm_enabled,
            interval_ms: sm_interval_ms,
        },
        dead_node_delay_ns,
        disk_watermarks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trim_checks_scale_with_mappings_but_cannot_spin() {
        assert_eq!(trim_interval(0, 0), PAGE_TRIM_INTERVAL);
        assert_eq!(trim_interval(1024, 1024), PAGE_TRIM_INTERVAL);
        assert_eq!(trim_interval(1025, 1024), Duration::from_millis(40));
        assert_eq!(trim_interval(8192, 1024), Duration::from_millis(10));
        assert_eq!(trim_interval(u64::MAX, 0), Duration::from_millis(10));
    }

    #[test]
    fn checkpoint_time_counts_towards_only_the_next_trim() {
        let mut elapsed = Some(Duration::from_secs(3));
        assert_eq!(
            next_trim_delay(PAGE_TRIM_INTERVAL, elapsed.take()),
            Duration::ZERO
        );
        assert_eq!(
            next_trim_delay(PAGE_TRIM_INTERVAL, elapsed.take()),
            PAGE_TRIM_INTERVAL
        );
        assert_eq!(
            next_trim_delay(PAGE_TRIM_INTERVAL, Some(Duration::from_millis(30))),
            Duration::from_millis(50)
        );
        assert_eq!(
            next_trim_delay(PAGE_TRIM_INTERVAL, Some(PAGE_TRIM_INTERVAL)),
            Duration::ZERO
        );
    }

    #[test]
    fn storage_membership_requires_consecutive_nodes_and_enough_tablets() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("cluster.json");
        let valid = |nodes: &[u64], tablets: u16, required_node| {
            let peers = nodes
                .iter()
                .map(|id| (*id, format!("127.0.0.1:{}", 9000 + id)))
                .collect::<BTreeMap<_, _>>();
            let manifest = serde_json::json!({"cluster":"test", "peers":peers, "tablets":tablets});
            std::fs::write(&path, manifest.to_string()).unwrap();
            load_and_validate_manifest(&path, required_node, &ProductOpenOptions::default()).is_ok()
        };
        assert!(valid(&[1, 2, 3], 2, None));
        assert!(valid(&[1, 2, 3, 4, 5, 6], 64, Some(6)));
        assert!(!valid(&[1, 2, 3, 4], 2, None));
        assert!(!valid(&[1, 2, 3, 4], 32, Some(5)));
        assert!(!valid(&[1, 2, 4, 5], 32, None));
        assert!(!valid(&[1, 2], 32, None));
        assert!(!valid(&[1, 2, 3, 4, 5, 6, 7], 32, None));
        assert!(valid(&[1], 8, Some(1)));
        assert!(!valid(&[1], 8, Some(2)));
        assert!(!valid(&[2], 8, None));
    }

    #[test]
    fn peer_allowed_cidrs_and_rfc6598_manifest_validation() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("cluster.json");

        // Legacy cluster.json without peer_allowed_cidrs remains compatible.
        let legacy = serde_json::json!({
            "cluster": "legacy",
            "tablets": 8,
            "peers": {
                "1": "10.0.0.1:9301",
                "2": "10.0.0.2:9301",
                "3": "10.0.0.3:9301"
            }
        });
        std::fs::write(&path, legacy.to_string()).unwrap();
        assert!(load_and_validate_manifest(&path, Some(1), &ProductOpenOptions::default()).is_ok());

        // RFC 6598 CGNAT (100.64.0.0/10) is allowed by default without extra config.
        let cgnat = serde_json::json!({
            "cluster": "cgnat",
            "tablets": 8,
            "peers": {
                "1": "100.64.0.1:9301",
                "2": "100.64.0.2:9301",
                "3": "100.127.255.254:9301"
            }
        });
        std::fs::write(&path, cgnat.to_string()).unwrap();
        assert!(
            load_and_validate_manifest(&path, Some(1), &ProductOpenOptions::default()).is_ok(),
            "RFC 6598 CGNAT peers must be accepted by default"
        );

        // Non-RFC-1918 enterprise VPC range (e.g. 21.196.213.193) is refused by default.
        let vpc21_default = serde_json::json!({
            "cluster": "vpc21-default",
            "tablets": 8,
            "peers": {
                "1": "21.196.213.191:9301",
                "2": "21.196.213.192:9301",
                "3": "21.196.213.193:9301"
            }
        });
        std::fs::write(&path, vpc21_default.to_string()).unwrap();
        assert!(
            load_and_validate_manifest(&path, Some(1), &ProductOpenOptions::default()).is_err()
        );

        // Explicit peer_allowed_cidrs allows 21.196.213.x (including join_peers).
        let vpc21_allowed = serde_json::json!({
            "cluster": "vpc21-allowed",
            "tablets": 8,
            "peer_allowed_cidrs": ["21.0.0.0/8"],
            "peers": {
                "1": "21.196.213.191:9301",
                "2": "21.196.213.192:9301",
                "3": "21.196.213.193:9301"
            },
            "join_peers": {
                "4": "21.196.213.194:9301"
            }
        });
        std::fs::write(&path, vpc21_allowed.to_string()).unwrap();
        assert!(
            load_and_validate_manifest(&path, Some(1), &ProductOpenOptions::default()).is_ok(),
            "configured 21.0.0.0/8 CIDR must allow 21.196.213.x peers and join_peers"
        );

        // Configuring 21.0.0.0/8 must still refuse undeclared public IPs such as 8.8.8.8.
        let vpc21_with_public = serde_json::json!({
            "cluster": "vpc21-public",
            "tablets": 8,
            "peer_allowed_cidrs": ["21.0.0.0/8"],
            "peers": {
                "1": "21.196.213.191:9301",
                "2": "21.196.213.192:9301",
                "3": "8.8.8.8:9301"
            }
        });
        std::fs::write(&path, vpc21_with_public.to_string()).unwrap();
        assert!(
            load_and_validate_manifest(&path, Some(1), &ProductOpenOptions::default()).is_err(),
            "undeclared public IP 8.8.8.8 must remain refused"
        );

        // Invalid CIDRs fail closed with an explicit CIDR error.
        for bad_cidr in [
            "",
            "not-a-cidr",
            "21.0.0.0",
            "21.0.0.0/0",
            "21.0.0.0/33",
            "21.0.0.0/+8",
            "21.0.0.256/8",
            "::/0",
            "2001:db8::/129",
            " 21.0.0.0/8 ",
        ] {
            let invalid = serde_json::json!({
                "cluster": "bad-cidr",
                "tablets": 8,
                "peer_allowed_cidrs": [bad_cidr],
                "peers": {
                    "1": "10.0.0.1:9301",
                    "2": "10.0.0.2:9301",
                    "3": "10.0.0.3:9301"
                }
            });
            std::fs::write(&path, invalid.to_string()).unwrap();
            let err = load_and_validate_manifest(&path, Some(1), &ProductOpenOptions::default())
                .err()
                .expect("invalid CIDR must fail closed");
            assert!(
                err.contains("CIDR"),
                "invalid CIDR {bad_cidr:?} should report CIDR parse error, got: {err}"
            );
        }
    }

    #[test]
    fn single_node_mode_has_one_voter_one_replica_and_cannot_grow() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("cluster.json");
        let manifest = serde_json::json!({
            "cluster":"solo", "tablets":8, "peers":{"1":"127.0.0.1:9001"},
            "join_peers":{"2":"127.0.0.1:9002"}
        });
        std::fs::write(&path, manifest.to_string()).unwrap();
        let error = load_and_validate_manifest(&path, Some(1), &ProductOpenOptions::default())
            .err()
            .unwrap();
        assert!(error.contains("single-node"), "{error}");
        assert_eq!(genesis_voters(1), [1]);
        assert_eq!(genesis_voters(3), VOTERS);
        assert_eq!(genesis_voters(6), VOTERS);
        let specs = product_specs(1, 8).unwrap();
        assert_eq!(specs.len(), 8);
        assert!(specs
            .iter()
            .all(|spec| spec.primary == NodeId(1) && spec.secondary.is_none()));
    }

    #[test]
    fn online_join_keeps_genesis_and_pins_accepted_addresses_across_restart() {
        let temp = tempfile::tempdir().unwrap();
        let config = temp.path().join("cluster.json");
        let dir = temp.path().join("disk");
        let tls = temp.path().join("tls");
        create_peer_certificates_for_nodes(&tls, 4).unwrap();
        let write = |joins: serde_json::Value| {
            let manifest = serde_json::json!({
                "cluster":"test", "tablets":16, "peers": {
                    "1":"127.0.0.1:9001", "2":"127.0.0.1:9002", "3":"127.0.0.1:9003"
                }, "join_peers":joins
            });
            std::fs::write(&config, manifest.to_string()).unwrap();
        };
        for invalid in [
            serde_json::json!({"3":"127.0.0.1:9004"}),
            serde_json::json!({"5":"127.0.0.1:9005"}),
            serde_json::json!({"4":"127.0.0.1:9002"}),
            serde_json::json!({"4":"127.0.0.1:0"}),
            serde_json::json!({"4":"192.0.2.1:9004"}),
        ] {
            write(invalid);
            assert!(load_and_validate_manifest(&config, Some(1), &Default::default()).is_err());
        }
        write(serde_json::json!({"4":"127.0.0.1:9004"}));
        let open =
            |bootstrap| ProductNode::open(dir.clone(), &config, &tls.join("node-4"), 4, bootstrap);
        for bootstrap in [true, false] {
            let node = open(bootstrap).unwrap();
            assert_eq!(node.rpc.peers.len(), 3);
            assert_eq!(node.rpc.addresses().len(), 4);
            assert!(node.runtime().product_storage_status()["tablets"]
                .as_array()
                .unwrap()
                .is_empty());
            node.close().unwrap();
        }
        write(serde_json::json!({"4":"127.0.0.1:9014"}));
        assert!(open(false).err().unwrap().contains("readdress"));
    }

    #[test]
    fn each_primary_has_two_replication_destinations_on_a_wide_route() {
        for count in 4..=MAX_STORAGE_NODES {
            let mut destinations = BTreeMap::<u64, BTreeSet<u64>>::new();
            for spec in product_specs(count, 64).unwrap() {
                let secondary = spec.secondary.unwrap();
                assert_ne!(spec.primary, secondary);
                destinations
                    .entry(spec.primary.0)
                    .or_default()
                    .insert(secondary.0);
            }
            assert_eq!(destinations.len(), count);
            assert!(destinations.values().all(|peers| peers.len() == 2));
        }
    }

    #[tokio::test]
    async fn cancelled_serve_keeps_the_process_lock_during_active_maintenance() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("disk");
        let manifest = temp.path().join("config.json");
        let tls = temp.path().join("tls");
        create_peer_certificates(&tls).unwrap();
        let listeners: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers = (1..=3)
            .zip(listeners.iter().map(|l| l.local_addr().unwrap().into()))
            .collect();
        std::fs::write(
            &manifest,
            serde_json::to_vec(&Manifest {
                cluster: "maintenance-lock".into(),
                join_peers: BTreeMap::new(),
                peer_allowed_cidrs: Vec::new(),
                peers,
                tablets: 2,
                cardinality_quotas: None,
                require_route_key: None,
                auth_tokens_file: None,
                route_key_shared_k: BTreeMap::new(),
                retention_period: None,
                self_monitoring: None,
                self_monitoring_interval: None,
                dead_node_delay: None,
                disk_high_watermark_percent: None,
                disk_critical_watermark_percent: None,
            })
            .unwrap(),
        )
        .unwrap();
        let node = Arc::new(
            ProductNode::open(dir.clone(), &manifest, &tls.join("node-2"), 2, true).unwrap(),
        );
        drop(listeners);

        let (entered, active) = tokio::sync::oneshot::channel();
        let (finish, wait) = std::sync::mpsc::channel();
        let gate = Mutex::new(Some((entered, wait)));
        let serve_node = node.clone();
        let serve = tokio::spawn(async move {
            serve_node
                .serve_with_maintenance("127.0.0.1:0", move |_, _| {
                    if let Some((entered, wait)) = gate.lock().take() {
                        entered.send(()).unwrap();
                        let _ = wait.recv_timeout(Duration::from_secs(10));
                    }
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(5), active)
            .await
            .unwrap()
            .unwrap();
        serve.abort();
        assert!(serve.await.unwrap_err().is_cancelled());
        drop(node);

        let fs = RealFs::default();
        let path = dir.join("tablet-process.lock");
        assert!(matches!(
            fs.lock_exclusive(&path),
            Err(err) if err.kind() == io::ErrorKind::WouldBlock
        ));
        finish.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match fs.lock_exclusive(&path) {
                    Ok(_) => break,
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(err) => panic!("reopen process lock: {err}"),
                }
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn retention_period_can_change_across_restarts_without_identity_mismatch() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("disk");
        let manifest_path = temp.path().join("config.json");
        let tls_dir = temp.path().join("tls");
        create_peer_certificates(&tls_dir).unwrap();
        let tls_dir = tls_dir.join("node-1");
        let peers = BTreeMap::from([
            (1, "127.0.0.1:19101".parse().unwrap()),
            (2, "127.0.0.1:19102".parse().unwrap()),
            (3, "127.0.0.1:19103".parse().unwrap()),
        ]);

        let write_manifest = |retention: Option<&str>| {
            std::fs::write(
                &manifest_path,
                serde_json::to_vec(&Manifest {
                    cluster: "retention-restart".into(),
                    join_peers: BTreeMap::new(),
                    peer_allowed_cidrs: Vec::new(),
                    peers: peers.clone(),
                    tablets: 2,
                    cardinality_quotas: None,
                    require_route_key: None,
                    auth_tokens_file: None,
                    route_key_shared_k: BTreeMap::new(),
                    retention_period: retention.map(str::to_string),
                    self_monitoring: None,
                    self_monitoring_interval: None,
                    dead_node_delay: None,
                    disk_high_watermark_percent: None,
                    disk_critical_watermark_percent: None,
                })
                .unwrap(),
            )
            .unwrap();
        };

        write_manifest(Some("7d"));
        let node = ProductNode::open(dir.clone(), &manifest_path, &tls_dir, 1, true).unwrap();
        assert_eq!(node.runtime.retention_period_ms(), Some(7 * 86_400_000));
        node.close().unwrap();
        drop(node);

        write_manifest(Some("30d"));
        let node = ProductNode::open(dir.clone(), &manifest_path, &tls_dir, 1, false).unwrap();
        assert_eq!(node.runtime.retention_period_ms(), Some(30 * 86_400_000));
        node.close().unwrap();
        drop(node);

        let node = ProductNode::open_with_retention(
            dir.clone(),
            &manifest_path,
            &tls_dir,
            1,
            false,
            Some(900_000),
        )
        .unwrap();
        assert_eq!(node.runtime.retention_period_ms(), Some(900_000));
        node.close().unwrap();
        drop(node);

        let node = ProductNode::open_with_options(
            dir.clone(),
            &manifest_path,
            &tls_dir,
            1,
            false,
            ProductOpenOptions {
                role: NodeRole::Storage,
                memory: Default::default(),
                retention_override_ms: Some(900_000),
                self_monitoring_override: Some(true),
                self_monitoring_interval_ms: Some(5_000),
                allow_anonymous: false,
                peer_listen: None,
            },
        )
        .unwrap();
        assert_eq!(node.runtime.node_role(), NodeRole::Storage);
        assert!(node.runtime.self_monitoring_config().enabled);
        assert_eq!(node.runtime.self_monitoring_config().interval_ms, 5_000);
        node.close().unwrap();
        drop(node);
    }

    #[tokio::test]
    async fn node1_recovers_genesis_initialization_after_crash_before_serve() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("disk");
        let manifest_path = temp.path().join("config.json");
        let tls_dir = temp.path().join("tls");
        create_peer_certificates(&tls_dir).unwrap();
        let tls_dir = tls_dir.join("node-1");
        let listeners: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let peers = (1..=3)
            .zip(listeners.iter().map(|l| l.local_addr().unwrap().into()))
            .collect();
        std::fs::write(
            &manifest_path,
            serde_json::to_vec(&Manifest {
                cluster: "genesis-retry".into(),
                join_peers: BTreeMap::new(),
                peer_allowed_cidrs: Vec::new(),
                require_route_key: None,
                auth_tokens_file: None,
                peers,
                tablets: 2,
                cardinality_quotas: None,
                route_key_shared_k: BTreeMap::new(),
                retention_period: None,
                self_monitoring: None,
                self_monitoring_interval: None,
                dead_node_delay: None,
                disk_high_watermark_percent: None,
                disk_critical_watermark_percent: None,
            })
            .unwrap(),
        )
        .unwrap();
        drop(listeners);

        // Simulate crash right after open(--tablet-bootstrap) before serve() ran initialize_genesis_voter().
        let first = ProductNode::open(dir.clone(), &manifest_path, &tls_dir, 1, true).unwrap();
        assert!(dir.join("tablet-enrolled").exists());
        assert!(dir.join("tablet-genesis-pending").exists());
        assert!(
            first.control.voter.quorum_lease_budget_ns() <= 1_584_000_000,
            "socket quorum lease budget must stay strictly below election_timeout_min (1600ms)"
        );
        first.close().unwrap();
        drop(first);

        // Reopen WITHOUT --tablet-bootstrap (as entrypoint.sh does once tablet-enrolled exists).
        let reopened = ProductNode::open(dir.clone(), &manifest_path, &tls_dir, 1, false).unwrap();
        assert!(reopened.genesis_pending_path.is_some());
        assert!(!reopened.control.voter.is_raft_initialized().await);
        reopened.ensure_genesis_initialized().await.unwrap();
        assert!(reopened.control.voter.is_raft_initialized().await);
        assert!(
            !dir.join("tablet-genesis-pending").exists(),
            "tablet-genesis-pending marker must be removed once genesis initialization succeeds"
        );
        reopened.close().unwrap();
    }
}

// SPDX-License-Identifier: Apache-2.0
//! One product process, one OpenRaft voter and one local tablet storage pool.

use crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS;
use crate::control_plane::socket::{publish, GatewayControlPlane, SocketControlPlane};
use crate::http_server::{
    client_listener_addrs, serve_cluster_http, serve_cluster_http_with_handoff,
};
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
use hourwing_tablet_contract::Clock;
use hourwing_tablet_store::{parse_retention_duration_ms, OnlineMaintenance};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use crate::peer_tls::create_peer_certificates;

mod auth_config;

const MIN_SELF_MONITORING_INTERVAL_MS: u64 = 500;
/// A stopping Raft leader waits at most this long for another voter to take over.
const LEADERSHIP_HANDOFF: Duration = Duration::from_secs(2);

/// Options controlling node role, retention policy, built-in self-monitoring and anonymous access.
#[derive(Clone, Debug, Default)]
pub struct ProductOpenOptions {
    pub role: NodeRole,
    pub retention_override_ms: Option<u64>,
    pub self_monitoring_override: Option<bool>,
    pub self_monitoring_interval_ms: Option<u64>,
    /// Serves the relaxed tenant policy on a client listener outside loopback.
    pub allow_anonymous: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    cluster: String,
    peers: BTreeMap<u64, SocketAddr>,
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
        let ParsedManifest {
            manifest,
            cardinality,
            auth_policy,
            retention_period_ms,
            self_monitoring,
            dead_node_delay_ns,
        } = load_and_validate_manifest(manifest, Some(node), &options)?;
        let peer_ids: Vec<u64> = manifest.peers.keys().copied().collect();
        let tls = Arc::new(PeerTls::load(tls_dir, PeerIdentity::Node(node), &peer_ids)?);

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
        let rpc = PeerRpc::new(node, Arc::new(identity.manifest.peers), tls);
        let specs = build_uniform_shared_specs(3, identity.manifest.tablets)?;
        let clock = Arc::new(SystemMonoClock::new());
        let control = SocketControlPlane::open(
            rpc.clone(),
            clock.clone(),
            state_path,
            enrolled,
            identity.manifest.route_key_shared_k,
            dead_node_delay_ns,
        )?;
        let mut cfg = ClusterRuntimeConfig::new(dir);
        cfg.auth_policy = auth_policy;
        cfg.allow_anonymous = options.allow_anonymous;
        cfg.node_count = 3;
        cfg.tablet_count = identity.manifest.tablets;
        // Keep production rotation and reclaim from being dominated by tiny simulator segments.
        cfg.pool_config.max_wal_segment_bytes = 32 * 1024 * 1024;
        cfg.pool_config.retention_period_ms = retention_period_ms;
        cfg.self_monitoring = self_monitoring;
        let generation = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_nanos();
        let cardinality = PrimaryCardinality::new(
            cfg.quota_limits,
            cardinality,
            enrolled.then(|| clock.now_millis()),
        );
        let control_for_status = control.clone();
        let runtime = ClusterRuntime::open_product(
            cfg,
            options.role,
            control.clone(),
            clock,
            ProductRuntime {
                cluster_name,
                rpc: rpc.clone(),
                generation: format!("{}-{generation}", std::process::id()),
                writes: Default::default(),
                fanout: Default::default(),
                cardinality: Mutex::new(cardinality),
                maintenance: Mutex::default(),
                maintenance_backlog: Default::default(),
                repair: Default::default(),
                raft_status: Some(Arc::new(move || control_for_status.status())),
                _dir_lock: Some(lock.clone()),
            },
            &specs,
            enrolled,
        )?;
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
        let addr = self.rpc.peers[&self.rpc.id];
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| format!("bind tablet RPC {addr}: {e}"))?;
        self.ensure_genesis_initialized().await?;
        let control = self.control.clone();
        let runtime = self.runtime.clone();
        let server = tokio::spawn(self.rpc.clone().serve(listener, move |peer, method, body| {
            let control = control.clone();
            let runtime = runtime.clone();
            async move {
                if peer_rpc::is_raft_method(method) {
                    return control.receive_raft(peer, method, &body).await;
                }
                if method == peer_rpc::PRIMARY_WRITE {
                    return runtime.receive_primary_rpc(body).await;
                }
                tokio::task::spawn_blocking(move || match method {
                    peer_rpc::ROUTING
                    | peer_rpc::ENSURE_ROUTE
                    | peer_rpc::HEARTBEAT
                    | peer_rpc::DEPART
                    | peer_rpc::COVERAGE
                    | peer_rpc::PRESENCE => control.receive_control(peer, method, &body),
                    peer_rpc::ENROLL => runtime.receive_enroll(&control, &body),
                    peer_rpc::BACKFILL => runtime.receive_backfill(&body),
                    peer_rpc::STATUS => peer_rpc::reply(Ok(serde_json::json!({
                        "raft": control.status(), "storage": runtime.product_storage_status(),
                    })))
                    .map_err(|e| e.to_string()),
                    _ => runtime.receive_product_rpc(peer, method, &body),
                })
                .await
                .map_err(|e| e.to_string())?
            }
        }));
        let _abort_server = AbortOnDrop(server.abort_handle());
        eprintln!(
            "hourwing: tablet node {} role {} pid {} RPC {addr} directory {}",
            self.rpc.id,
            self.runtime.node_role().as_str(),
            std::process::id(),
            self.runtime.cluster_dir().display()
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
                let heartbeat = tokio::task::spawn_blocking(move || {
                    control.bootstrap_catalog_if_needed(&specs);
                    runtime.product_heartbeat();
                });
                let _ = tokio::join!(heartbeat, presence.announce_presence());
            }
        });
        let _abort_heartbeat = AbortOnDrop(heartbeat.abort_handle());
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
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => return Ok::<(), String>(()),
                    _ = tokio::time::sleep(Duration::from_millis(1000)) => {}
                }
                let work_runtime = runtime.clone();
                let step = step.clone();
                worker = match tokio::task::spawn_blocking(move || {
                    step(&work_runtime, &mut worker);
                    worker
                })
                .await
                {
                    Ok(worker) => worker,
                    Err(err) => {
                        let error = format!("tablet maintenance worker: {err}");
                        runtime.record_product_maintenance_failure(&error);
                        return Err(error);
                    }
                };
            }
        });
        let (stop_self_mon, self_mon_task) =
            spawn_self_monitoring_if_enabled(self.runtime.clone(), listen.to_owned());
        let control = self.control.clone();
        let runtime = self.runtime.clone();
        let result = serve_cluster_http_with_handoff(self.runtime.clone(), listen, || async move {
            // Move this node's tablets first, while it still leads if it does, then leadership.
            let departure = runtime.depart(&control).await;
            eprintln!("hourwing: departure took {} ms", departure.as_millis());
            control.await_primaries_installed(LEADERSHIP_HANDOFF).await;
            if let Some(leader) = control.hand_off_leadership(LEADERSHIP_HANDOFF).await {
                eprintln!("hourwing: handed Raft leadership to node {leader}");
            }
        })
        .await;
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
            cardinality,
            auth_policy,
            retention_period_ms,
            self_monitoring,
            ..
        } = load_and_validate_manifest(manifest_path, None, &options)?;
        let peer_ids: Vec<u64> = manifest.peers.keys().copied().collect();
        let tls = Arc::new(PeerTls::load(tls_dir, PeerIdentity::Gateway, &peer_ids)?);
        let cluster_name = manifest.cluster.clone();
        let peer_count = manifest.peers.len();
        let rpc = PeerRpc::new(peer_rpc::GATEWAY_SENDER_ID, Arc::new(manifest.peers), tls);
        let specs = build_uniform_shared_specs(3, manifest.tablets)?;
        let clock = Arc::new(SystemMonoClock::new());
        let control = GatewayControlPlane::new(rpc.clone(), clock.clone());
        let mut cfg = ClusterRuntimeConfig::new(PathBuf::new());
        cfg.auth_policy = auth_policy;
        cfg.allow_anonymous = options.allow_anonymous;
        cfg.node_count = 3;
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
                rpc,
                generation: format!("gw-{}-{generation}", std::process::id()),
                writes: Default::default(),
                fanout: Default::default(),
                cardinality: Mutex::new(cardinality),
                maintenance: Mutex::default(),
                maintenance_backlog: Default::default(),
                repair: Default::default(),
                raft_status: None,
                _dir_lock: None,
            },
            &specs,
        )?;
        Ok(Self {
            cluster_name,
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
        eprintln!(
            "hourwing: stateless gateway role=gateway cluster={} peers={} pid={}",
            self.cluster_name,
            self.peer_count,
            std::process::id()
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
    cardinality: CardinalityConfig,
    auth_policy: hourwing_router::AuthPolicy,
    retention_period_ms: Option<u64>,
    self_monitoring: SelfMonitoringConfig,
    dead_node_delay_ns: u64,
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
    for (key, &k) in &manifest.route_key_shared_k {
        RouteKey::parse_user_key(key)
            .map_err(|e| format!("invalid route_key_shared_k key: {e}"))?;
        ScopePlacement::Shared { k }
            .validate()
            .map_err(|e| format!("invalid route_key_shared_k value for {key}: {e}"))?;
    }
    let peers = &manifest.peers;
    let node_ok = required_node.is_none_or(|n| peers.contains_key(&n));
    if manifest.cluster.trim().is_empty()
        || peers.keys().copied().ne(1..=3)
        || !node_ok
        || peers.values().copied().collect::<BTreeSet<_>>().len() != 3
        || peers
            .values()
            .any(|addr| addr.port() == 0 || !private(addr.ip()))
        || manifest.tablets < 2
        || !manifest.tablets.is_power_of_two()
        || manifest.tablets > 4096
    {
        return Err("tablet manifest requires a name, distinct private/loopback sockets for nodes 1–3, and a power-of-two tablet count in 2..=4096".into());
    }
    Ok(ParsedManifest {
        manifest,
        cardinality,
        auth_policy,
        retention_period_ms,
        self_monitoring: SelfMonitoringConfig {
            enabled: sm_enabled,
            interval_ms: sm_interval_ms,
        },
        dead_node_delay_ns,
    })
}

fn private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            .zip(listeners.iter().map(|l| l.local_addr().unwrap()))
            .collect();
        std::fs::write(
            &manifest,
            serde_json::to_vec(&Manifest {
                cluster: "maintenance-lock".into(),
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
                retention_override_ms: Some(900_000),
                self_monitoring_override: Some(true),
                self_monitoring_interval_ms: Some(5_000),
                allow_anonymous: false,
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
            .zip(listeners.iter().map(|l| l.local_addr().unwrap()))
            .collect();
        std::fs::write(
            &manifest_path,
            serde_json::to_vec(&Manifest {
                cluster: "genesis-retry".into(),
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

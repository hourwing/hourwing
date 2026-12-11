// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::peer_rpc::{self, PeerRpc};
use hourwing_faultfs::{write_all_at, File as _, Fs, Open, RealFs};
use openraft::error::Fatal;
use openraft::raft::{StreamAppendError, StreamAppendResult};
use openraft::SnapshotPolicy;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

pub(super) struct RaftDisk {
    fs: RealFs,
    path: PathBuf,
    failed: AtomicBool,
}

pub(crate) fn publish(path: &Path, fs: &RealFs, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    let file = fs.open(
        &tmp,
        Open {
            create: true,
            truncate: true,
            ..Open::RW
        },
    )?;
    write_all_at(&file, bytes, 0)?;
    file.sync_all()?;
    fs.rename(&tmp, path)?;
    fs.sync_dir(
        path.parent()
            .ok_or_else(|| io::Error::other("state path has no parent"))?,
    )
}

impl RaftDisk {
    /// Opens the durable voter state at `path`. A voter that never enrolled starts empty.
    fn open_store(path: PathBuf, enrolled: bool) -> Result<CpRaftStore, String> {
        let disk = Arc::new(RaftDisk {
            fs: RealFs::default(),
            path,
            failed: AtomicBool::new(false),
        });
        let inner = match std::fs::read(&disk.path) {
            Ok(bytes) => {
                // Stabilize a visible rename following a process crash.
                disk.fs
                    .sync_dir(disk.path.parent().ok_or("missing Raft parent")?)
                    .map_err(|e| e.to_string())?;
                serde_json::from_slice::<CpStoreInner>(&bytes)
                    .map_err(|e| format!("load raft-state.json: {e}"))?
            }
            Err(err) if !enrolled && err.kind() == io::ErrorKind::NotFound => {
                let state = CpStoreInner::default();
                disk.persist(&state).map_err(|e| e.to_string())?;
                state
            }
            Err(e) => return Err(format!("open raft-state.json: {e}")),
        };
        Ok(CpRaftStore {
            committed_mutations_atomic: Arc::new(AtomicU64::new(
                inner.catalog.committed_client_mutations,
            )),
            inner: Arc::new(RwLock::new(inner)),
            disk: Some(disk),
        })
    }

    pub(super) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(super) fn persist(&self, state: &CpStoreInner) -> io::Result<()> {
        if self.is_failed() {
            return Err(io::Error::other(
                "Raft storage has stopped after a write failure",
            ));
        }
        (|| {
            let bytes = serde_json::to_vec(state)?;
            publish(&self.path, &self.fs, &bytes)
        })()
        .inspect_err(|_| self.failed.store(true, Ordering::Release))
    }
}

#[derive(Clone, Default)]
pub(super) struct QuorumContacts(Arc<Mutex<BTreeMap<u64, (u64, MonoInstant)>>>);

impl QuorumContacts {
    fn record(&self, peer: u64, term: u64, sent: MonoInstant) {
        let mut contacts = self.0.lock();
        let entry = contacts.entry(peer).or_insert((term, sent));
        if (term, sent) > *entry {
            *entry = (term, sent);
        }
    }

    pub(super) fn copy_term(&self, term: u64, into: &mut BTreeMap<u64, MonoInstant>) {
        for (&peer, &(ack_term, sent)) in self.0.lock().iter() {
            if ack_term == term {
                into.insert(peer, sent);
            }
        }
    }
}

#[derive(Clone)]
struct SocketNetwork {
    rpc: PeerRpc,
    clock: Arc<dyn Clock>,
    contacts: QuorumContacts,
}

struct SocketConnection {
    network: SocketNetwork,
    target: u64,
}

impl RaftNetworkFactory<CpTypeConfig> for SocketNetwork {
    type Network = SocketConnection;

    async fn new_client(&mut self, target: u64, _: &BasicNode) -> Self::Network {
        SocketConnection {
            network: self.clone(),
            target,
        }
    }
}

impl SocketConnection {
    /// Sends one Raft RPC and returns before `timeout`, as `RaftNetworkV2` requires.
    async fn call<R: serde::de::DeserializeOwned>(
        &self,
        frame: io::Result<peer_rpc::Frame>,
        timeout: Duration,
    ) -> Result<R, Unreachable<CpTypeConfig>> {
        let frame = frame.map_err(|err| Unreachable::new(&err))?;
        self.network
            .rpc
            .call_frame_async(self.target, frame, timeout)
            .await
            .map_err(|err| Unreachable::new(&err))
    }
}

/// A full snapshot travels as one `SNAPSHOT` request: a four-byte header length, the JSON
/// [`SnapshotHeader`] and the raw snapshot bytes.
#[derive(Serialize, Deserialize)]
struct SnapshotHeader {
    vote: CpVote,
    meta: CpSnapshotMeta,
}

fn encode_snapshot(
    rpc: &PeerRpc,
    vote: CpVote,
    snapshot: &CpSnapshot,
) -> io::Result<peer_rpc::Frame> {
    let header = serde_json::to_vec(&SnapshotHeader {
        vote,
        meta: snapshot.meta.clone(),
    })?;
    let header_len = u32::try_from(header.len()).map_err(io::Error::other)?;
    rpc.encode_raw_with(
        peer_rpc::SNAPSHOT,
        4 + header.len() + snapshot.snapshot.len(),
        |out, _| {
            out.extend_from_slice(&header_len.to_be_bytes());
            out.extend_from_slice(&header);
            out.extend_from_slice(&snapshot.snapshot);
            Ok(())
        },
    )
}

fn decode_snapshot(body: &[u8]) -> Result<(CpVote, CpSnapshot), String> {
    let (len, rest) = body
        .split_first_chunk::<4>()
        .ok_or("truncated snapshot header")?;
    let len = u32::from_be_bytes(*len) as usize;
    if len > rest.len() {
        return Err("truncated snapshot header".into());
    }
    let (header, data) = rest.split_at(len);
    let SnapshotHeader { vote, meta } = parse(header)?;
    Ok((
        vote,
        CpSnapshot {
            meta,
            snapshot: data.to_vec(),
        },
    ))
}

impl RaftNetworkV2<CpTypeConfig> for SocketConnection {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<CpTypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let sent = self.network.clock.now();
        let committed_term = req.vote.committed.then_some(req.vote.leader_id.term);
        let frame = self.network.rpc.encode_json(peer_rpc::APPEND, &req);
        let reply: Result<StreamAppendResult<CpTypeConfig>, RaftError<CpTypeConfig>> =
            self.call(frame, option.soft_ttl()).await?;
        let result = reply.map_err(|err| Unreachable::new(&err))?;
        if let (Some(term), Ok(_)) = (committed_term, &result) {
            self.network.contacts.record(self.target, term, sent);
        }
        Ok(result.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        req: VoteRequest<CpTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let frame = self.network.rpc.encode_json(peer_rpc::VOTE, &req);
        let reply: Result<VoteResponse<CpTypeConfig>, RaftError<CpTypeConfig>> =
            self.call(frame, option.soft_ttl()).await?;
        Ok(reply.map_err(|err| Unreachable::new(&err))?)
    }

    async fn full_snapshot(
        &mut self,
        vote: CpVote,
        snapshot: CpSnapshot,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<CpTypeConfig>, StreamingError<CpTypeConfig>> {
        let frame = encode_snapshot(&self.network.rpc, vote, &snapshot);
        let call = self.call::<Result<SnapshotResponse<CpTypeConfig>, Fatal<CpTypeConfig>>>(
            frame,
            option.soft_ttl(),
        );
        tokio::select! {
            closed = cancel => Err(StreamingError::Closed(closed)),
            reply = call => Ok(reply?.map_err(|err| Unreachable::new(&err))?),
        }
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(Duration::from_millis(150))))
    }
}

#[derive(Serialize, Deserialize)]
struct RoutingState {
    catalog: CpReplicatedCatalog,
    healthy: BTreeMap<NodeId, bool>,
    watermarks: Vec<((ScopeGroupId, TabletId, NodeId), u64)>,
    leases: Vec<((TabletId, Epoch, NodeId), bool)>,
}

type Watermarks = Vec<(ScopeGroupId, TabletId, u64)>;

#[derive(Clone)]
struct CachedLeaderRouting {
    key: LeaderRoutingKey,
    valid_until_mono: MonoInstant,
    snapshot: Arc<RoutingTableSnapshot>,
    reply_bytes: Arc<Vec<u8>>,
}

pub(crate) struct SocketControlPlane {
    pub(crate) voter: OpenRaftVoterHandle,
    pub(super) rpc: PeerRpc,
    route_key_shared_k: BTreeMap<String, u16>,
    leader_routing_cache: Mutex<Option<CachedLeaderRouting>>,
    follower_routing_cache: Mutex<Option<(Vec<u8>, Arc<RoutingTableSnapshot>)>>,
}

impl SocketControlPlane {
    pub(crate) fn open(
        rpc: PeerRpc,
        clock: Arc<dyn Clock>,
        path: PathBuf,
        enrolled: bool,
        route_key_shared_k: BTreeMap<String, u16>,
    ) -> Result<Arc<Self>, String> {
        let store = RaftDisk::open_store(path, enrolled)?;
        let lease_timing = LeaseTimingConfig::default();
        const SOCKET_ELECTION_TIMEOUT_MIN_MS: u64 = 1600;
        let config = Arc::new(
            Config {
                cluster_name: "hourwing-tablet".into(),
                heartbeat_interval: 500,
                election_timeout_min: SOCKET_ELECTION_TIMEOUT_MIN_MS,
                election_timeout_max: lease_timing.t_election_timeout_ns / 1_000_000,
                // A full snapshot is one RPC; it must finish within three quarters of this.
                install_snapshot_timeout: 10_000,
                snapshot_policy: SnapshotPolicy::LogsSinceLast(16),
                max_in_snapshot_log_to_keep: 0,
                replication_lag_threshold: 32,
                purge_batch_size: 1,
                ..Config::default()
            }
            .validate()
            .map_err(|e| e.to_string())?,
        );
        let executor = Arc::new(DedicatedRaftExecutor::new().map_err(|e| e.to_string())?);
        let contacts = QuorumContacts::default();
        let net = SocketNetwork {
            rpc: rpc.clone(),
            clock: clock.clone(),
            contacts: contacts.clone(),
        };
        let (log, sm) = (store.clone(), store.clone());
        let id = rpc.id;
        let raft = executor
            .run_sync(async move { Raft::new(id, config, net, log, sm).await })
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        Ok(Arc::new(Self {
            voter: OpenRaftVoterHandle {
                voter_id: NodeId(id),
                all_voters: rpc.peers.keys().copied().collect(),
                raft,
                store,
                quorum_source: QuorumSource::Socket(contacts),
                clock,
                lease_timing,
                quorum_lease_window_ns: SOCKET_ELECTION_TIMEOUT_MIN_MS * 1_000_000,
                volatile: Arc::new(Mutex::new(LeaderVolatileMemory::new())),
                executor,
            },
            rpc,
            route_key_shared_k,
            leader_routing_cache: Mutex::new(None),
            follower_routing_cache: Mutex::new(None),
        }))
    }

    pub(crate) async fn initialize_genesis_voter(&self) -> Result<(), String> {
        if self.rpc.id == 1
            && !self
                .voter
                .raft
                .is_initialized()
                .await
                .map_err(|e| e.to_string())?
        {
            let members = self
                .rpc
                .peers
                .iter()
                .map(|(&id, addr)| {
                    (
                        id,
                        BasicNode {
                            addr: addr.to_string(),
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>();
            self.voter
                .raft
                .initialize(members)
                .await
                .map_err(|e| format!("initialize Raft: {e}"))?;
        }
        Ok(())
    }

    pub(crate) fn bootstrap_catalog_if_needed(&self, specs: &[InitialTabletSpec]) {
        if self.voter.is_raft_leader()
            && self.voter.store.catalog_snapshot().storage_nodes.is_empty()
            && self.voter.ensure_linearizable_leader().is_ok()
            && self.voter.store.catalog_snapshot().storage_nodes.is_empty()
        {
            let _ = self.voter.propose(CpRequest::BootstrapCluster {
                storage_nodes: self.rpc.peers.keys().copied().collect(),
                shared_shuffle_k: DEFAULT_SHARED_SHUFFLE_K,
                initial_tablets: specs.iter().map(SerTabletSpec::from).collect(),
            });
        }
    }

    // Raft RPCs run directly on async I/O. Client commands and leases use a blocking thread
    // so the Raft executor can process the quorum messages they depend on.
    pub(crate) async fn receive_raft(
        &self,
        from: u64,
        method: u8,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        let raft = &self.voter.raft;
        let bytes = match method {
            peer_rpc::VOTE => {
                let req: VoteRequest<CpTypeConfig> = parse(body)?;
                if req.vote.leader_id.node_id != from {
                    return Err("vote sender mismatch".into());
                }
                peer_rpc::reply(Ok(raft.vote(req).await))
            }
            peer_rpc::APPEND => {
                let req: AppendEntriesRequest<CpTypeConfig> = parse(body)?;
                if req.vote.leader_id.node_id != from {
                    return Err("append sender mismatch".into());
                }
                // The conflict hint is dropped; the leader then finds the match by search.
                let result = raft
                    .append_entries(req)
                    .await
                    .map(|append| append.map_err(StreamAppendError::from));
                peer_rpc::reply(Ok(result))
            }
            peer_rpc::SNAPSHOT => {
                let (vote, snapshot) = decode_snapshot(body)?;
                if vote.leader_id.node_id != from {
                    return Err("snapshot sender mismatch".into());
                }
                peer_rpc::reply(Ok(raft.install_full_snapshot(vote, snapshot).await))
            }
            _ => return Err("unknown Raft RPC".into()),
        };
        bytes.map_err(|e| e.to_string())
    }

    fn leader(&self) -> Result<u64, ControlPlaneError> {
        self.voter
            .raft_metrics()
            .current_leader
            .ok_or(ControlPlaneError::NotLeader { leader_hint: None })
    }

    fn leader_cached_routing(&self) -> Result<CachedLeaderRouting, ControlPlaneError> {
        let now = self.voter.clock.now();
        let key = self.voter.leader_routing_probe(now)?;
        {
            let cache = self.leader_routing_cache.lock();
            if let Some(cached) = cache.as_ref() {
                if cached.key == key && now.0 <= cached.valid_until_mono.0 {
                    return Ok(cached.clone());
                }
            }
        }
        let (catalog, overlay, key, valid_until_mono) =
            self.voter.routing_state_with_deadline(now)?;
        let snapshot = Arc::new(catalog.build_routing_snapshot(&overlay)?);
        let state = RoutingState {
            catalog,
            healthy: overlay.heartbeat_healthy_override,
            watermarks: overlay.watermarks.into_iter().collect(),
            leases: overlay.primary_lease_valid.into_iter().collect(),
        };
        let reply_bytes = Arc::new(
            peer_rpc::reply(Ok(Ok::<RoutingState, ControlPlaneError>(state)))
                .map_err(|e| ControlPlaneError::Internal(e.to_string()))?,
        );
        let entry = CachedLeaderRouting {
            key,
            valid_until_mono,
            snapshot,
            reply_bytes,
        };
        *self.leader_routing_cache.lock() = Some(entry.clone());
        Ok(entry)
    }

    fn leader_ensure_route(&self, key: &str) -> Result<ScopeId, ControlPlaneError> {
        self.voter
            .require_leader_with_quorum(self.voter.clock.now())?;
        let route =
            RouteKey::parse(key).map_err(|e| ControlPlaneError::InvalidMutation(e.to_string()))?;
        self.voter
            .ensure_route_key_with_k(&route, self.route_key_shared_k.get(route.as_str()).copied())
    }

    fn leader_heartbeat(
        &self,
        from: NodeId,
        watermarks: &Watermarks,
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError> {
        let now = self.voter.clock.now();
        self.voter
            .process_heartbeat_in_memory(from, now, now, watermarks)
    }

    pub(crate) fn receive_control(
        &self,
        from: u64,
        method: u8,
        body: &[u8],
    ) -> Result<Vec<u8>, String> {
        match method {
            peer_rpc::ROUTING => match self.leader_cached_routing() {
                Ok(cached) => Ok((*cached.reply_bytes).clone()),
                Err(err) => peer_rpc::reply(Ok(Err::<RoutingState, ControlPlaneError>(err)))
                    .map_err(|e| e.to_string()),
            },
            peer_rpc::ENSURE_ROUTE => {
                let key: String = parse(body)?;
                peer_rpc::reply(Ok(self.leader_ensure_route(&key))).map_err(|e| e.to_string())
            }
            peer_rpc::HEARTBEAT => {
                let wm: Watermarks = parse(body)?;
                peer_rpc::reply(Ok(self.leader_heartbeat(NodeId(from), &wm)))
                    .map_err(|e| e.to_string())
            }
            _ => Err("unknown control-plane RPC".into()),
        }
    }

    pub(crate) fn status(&self) -> serde_json::Value {
        let m = self.voter.raft_metrics();
        let state = self.voter.store.inner.read();
        serde_json::json!({
            "leader": m.current_leader, "term": m.current_term, "applied": state.last_applied_log,
            "committed": state.committed, "vote": state.vote, "snapshot": state.current_snapshot.as_ref().map(|(m, _)| m),
            "snapshot_installs": state.snapshots_installed, "catalog_version": state.catalog.catalog_version,
            "members": state.last_membership.membership().voter_ids().collect::<Vec<_>>(),
            "routes": state.catalog.route_key_to_scope,
        })
    }
}

pub(crate) fn parse<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    serde_json::from_slice(bytes).map_err(|e| e.to_string())
}

fn rpc_error(e: io::Error) -> ControlPlaneError {
    ControlPlaneError::QuorumUnavailable(e.to_string())
}

fn unsupported() -> ControlPlaneError {
    ControlPlaneError::InvalidMutation("operation is unavailable in static product mode".into())
}

impl ControlPlaneService for SocketControlPlane {
    fn routing_snapshot(
        &self,
        _: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let leader = self.leader()?;
        if leader == self.rpc.id {
            return Ok(self.leader_cached_routing()?.snapshot);
        }
        let raw_reply = self
            .rpc
            .call_reply_bytes(leader, peer_rpc::ROUTING, &())
            .map_err(rpc_error)?;
        {
            let cache = self.follower_routing_cache.lock();
            if let Some((cached_bytes, cached_snap)) = cache.as_ref() {
                if cached_bytes == &raw_reply {
                    return Ok(Arc::clone(cached_snap));
                }
            }
        }
        let RoutingState {
            catalog,
            healthy,
            watermarks,
            leases,
        } = peer_rpc::decode_reply::<Result<RoutingState, ControlPlaneError>>(&raw_reply)
            .map_err(rpc_error)??;
        let snap = Arc::new(catalog.build_routing_snapshot(&VolatileLeaderOverlay {
            default_genesis_lease_valid: false,
            heartbeat_healthy_override: healthy,
            watermarks: watermarks.into_iter().collect(),
            primary_lease_valid: leases.into_iter().collect(),
        })?);
        *self.follower_routing_cache.lock() = Some((raw_reply, Arc::clone(&snap)));
        Ok(snap)
    }

    fn ensure_route_key(&self, key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        let leader = self.leader()?;
        if leader == self.rpc.id {
            self.leader_ensure_route(key.as_str())
        } else {
            self.rpc
                .call(leader, peer_rpc::ENSURE_ROUTE, &key.as_str())
                .map_err(rpc_error)?
        }
    }

    fn process_heartbeat_in_memory(
        &self,
        node_id: NodeId,
        _: MonoInstant,
        _: MonoInstant,
        watermarks: &[(ScopeGroupId, TabletId, u64)],
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError> {
        if node_id.0 != self.rpc.id {
            return Err(ControlPlaneError::InvalidMutation(
                "cannot heartbeat for another process".into(),
            ));
        }
        let leader = self.leader()?;
        if leader == self.rpc.id {
            self.leader_heartbeat(node_id, &watermarks.to_vec())
        } else {
            self.rpc
                .call(leader, peer_rpc::HEARTBEAT, &watermarks)
                .map_err(rpc_error)?
        }
    }

    fn committed_raft_mutation_count(&self) -> u64 {
        self.voter.committed_raft_mutation_count()
    }
    fn set_node_membership(&self, _: NodeId, _: bool) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }
    fn set_scope_quota(&self, _: ScopeId, _: QuotaLimits) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }
    fn promote_scope_to_dedicated(
        &self,
        _: ScopeId,
        _: ScopeGroupId,
        _: i64,
        _: Vec<InitialTabletSpec>,
    ) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }
    fn record_coverage_milestone(&self, _: CoverageMilestone) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }
    fn confirm_lease_revoked(
        &self,
        _: NodeId,
        _: TabletId,
        _: Epoch,
        _: MonoInstant,
    ) -> Result<(), ControlPlaneError> {
        Err(unsupported())
    }
}

/// Stateless control-plane client used by `--role=gateway` nodes.
///
/// Discovers the current Raft leader across the configured storage peers, caches its ID
/// and serialized routing snapshot bytes, and automatically hops on `NotLeader` hints or
/// unreachable peers without participating in consensus or holding any local disk state.
pub(crate) struct GatewayControlPlane {
    rpc: PeerRpc,
    cached_leader: Mutex<Option<u64>>,
    routing_cache: Mutex<Option<(Vec<u8>, Arc<RoutingTableSnapshot>)>>,
}

impl GatewayControlPlane {
    pub(crate) fn new(rpc: PeerRpc) -> Arc<Self> {
        Arc::new(Self {
            rpc,
            cached_leader: Mutex::new(None),
            routing_cache: Mutex::new(None),
        })
    }

    fn peer_order(&self) -> Vec<u64> {
        let preferred = *self.cached_leader.lock();
        let mut order = Vec::with_capacity(self.rpc.peers.len());
        if let Some(id) = preferred {
            if self.rpc.peers.contains_key(&id) {
                order.push(id);
            }
        }
        for &id in self.rpc.peers.keys() {
            if Some(id) != preferred {
                order.push(id);
            }
        }
        order
    }

    fn try_leader_op<T, F>(&self, mut op: F) -> Result<T, ControlPlaneError>
    where
        F: FnMut(u64) -> Result<T, ControlPlaneError>,
    {
        let fallback_order = self.peer_order();
        let mut fallback_idx = 0usize;
        let mut visited = Vec::with_capacity(fallback_order.len());
        let mut next_target = fallback_order.first().copied();
        let mut last_err =
            ControlPlaneError::QuorumUnavailable("no storage peers configured".into());

        while let Some(target) = next_target {
            visited.push(target);
            match op(target) {
                Ok(val) => {
                    *self.cached_leader.lock() = Some(target);
                    return Ok(val);
                }
                Err(ControlPlaneError::NotLeader { leader_hint }) => {
                    last_err = ControlPlaneError::NotLeader { leader_hint };
                    if let Some(NodeId(hint)) = leader_hint {
                        if self.rpc.peers.contains_key(&hint) && !visited.contains(&hint) {
                            *self.cached_leader.lock() = Some(hint);
                            next_target = Some(hint);
                            continue;
                        }
                    }
                    let mut cached = self.cached_leader.lock();
                    if *cached == Some(target) {
                        *cached = None;
                    }
                }
                Err(err) => {
                    last_err = err;
                    let mut cached = self.cached_leader.lock();
                    if *cached == Some(target) {
                        *cached = None;
                    }
                }
            }
            next_target = None;
            while fallback_idx < fallback_order.len() {
                let cand = fallback_order[fallback_idx];
                fallback_idx += 1;
                if !visited.contains(&cand) {
                    next_target = Some(cand);
                    break;
                }
            }
        }
        Err(last_err)
    }
}

impl ControlPlaneService for GatewayControlPlane {
    fn routing_snapshot(
        &self,
        _: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        self.try_leader_op(|target| {
            let raw_reply = self
                .rpc
                .call_reply_bytes(target, peer_rpc::ROUTING, &())
                .map_err(rpc_error)?;
            {
                let cache = self.routing_cache.lock();
                if let Some((cached_bytes, cached_snap)) = cache.as_ref() {
                    if cached_bytes == &raw_reply {
                        return Ok(Arc::clone(cached_snap));
                    }
                }
            }
            let RoutingState {
                catalog,
                healthy,
                watermarks,
                leases,
            } = peer_rpc::decode_reply::<Result<RoutingState, ControlPlaneError>>(&raw_reply)
                .map_err(rpc_error)??;
            let snap = Arc::new(catalog.build_routing_snapshot(&VolatileLeaderOverlay {
                default_genesis_lease_valid: false,
                heartbeat_healthy_override: healthy,
                watermarks: watermarks.into_iter().collect(),
                primary_lease_valid: leases.into_iter().collect(),
            })?);
            *self.routing_cache.lock() = Some((raw_reply, Arc::clone(&snap)));
            Ok(snap)
        })
    }

    fn ensure_route_key(&self, key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        self.try_leader_op(|target| {
            self.rpc
                .call(target, peer_rpc::ENSURE_ROUTE, &key.as_str())
                .map_err(rpc_error)?
        })
    }

    fn process_heartbeat_in_memory(
        &self,
        _: NodeId,
        _: MonoInstant,
        _: MonoInstant,
        _: &[(ScopeGroupId, TabletId, u64)],
    ) -> Result<HeartbeatLeaseGrant, ControlPlaneError> {
        Err(ControlPlaneError::InvalidMutation(
            "gateway node cannot emit storage heartbeats".into(),
        ))
    }

    fn committed_raft_mutation_count(&self) -> u64 {
        0
    }

    fn set_node_membership(&self, _: NodeId, _: bool) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }

    fn set_scope_quota(&self, _: ScopeId, _: QuotaLimits) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }

    fn promote_scope_to_dedicated(
        &self,
        _: ScopeId,
        _: ScopeGroupId,
        _: i64,
        _: Vec<InitialTabletSpec>,
    ) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }

    fn record_coverage_milestone(&self, _: CoverageMilestone) -> Result<u64, ControlPlaneError> {
        Err(unsupported())
    }

    fn confirm_lease_revoked(
        &self,
        _: NodeId,
        _: TabletId,
        _: Epoch,
        _: MonoInstant,
    ) -> Result<(), ControlPlaneError> {
        Err(unsupported())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::testing::log::{StoreBuilder, Suite};
    use openraft::type_config::TypeConfigExt;
    use openraft::StorageError;

    /// A fresh durable store per run of the openraft storage suite.
    struct DiskStores;

    impl StoreBuilder<CpTypeConfig, CpRaftStore, CpRaftStore, tempfile::TempDir> for DiskStores {
        async fn build(
            &self,
        ) -> Result<(tempfile::TempDir, CpRaftStore, CpRaftStore), StorageError<CpTypeConfig>>
        {
            let dir = tempfile::tempdir()
                .map_err(|e| StorageError::write(CpTypeConfig::err_from_error(&e)))?;
            let store = RaftDisk::open_store(dir.path().join("raft-state.json"), false)
                .map_err(|e| StorageError::write(CpTypeConfig::err_from_string(e)))?;
            Ok((dir, store.clone(), store))
        }
    }

    #[tokio::test]
    async fn durable_store_passes_the_openraft_storage_suite() {
        Suite::test_all(DiskStores).await.unwrap();
    }

    fn log_id(term: u64, index: u64) -> CpLogId {
        CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId { term, node_id: 1 },
            index,
        )
    }

    /// `testdata/openraft-0.9-raft-state.json` was written by a 0.9 voter after 20 route keys:
    /// it holds a snapshot at index 15, purged logs and log entries 16..=22.
    #[tokio::test]
    async fn voter_state_written_by_openraft_0_9_opens_and_restarts_raft() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        std::fs::write(
            &path,
            include_bytes!("testdata/openraft-0.9-raft-state.json"),
        )
        .unwrap();
        let store = RaftDisk::open_store(path.clone(), true).unwrap();
        let (meta, bytes) = {
            let state = store.inner.read();
            assert_eq!(
                state.vote.map(|v| (v.leader_id.term, v.committed)),
                Some((1, true))
            );
            assert_eq!(state.committed, Some(log_id(1, 22)));
            assert_eq!(state.last_purged_log_id, Some(log_id(1, 15)));
            assert_eq!(
                state.log.keys().copied().collect::<Vec<_>>(),
                (16..=22).collect::<Vec<_>>()
            );
            assert_eq!(state.last_applied_log, Some(log_id(1, 22)));
            assert_eq!(state.catalog.route_key_to_scope.len(), 20);
            state.current_snapshot.clone().unwrap()
        };
        assert_eq!(meta.last_log_id, Some(log_id(1, 15)));
        // The 0.9 snapshot image installs on a 0.10 state machine.
        let mut fresh = CpRaftStore::new();
        fresh.install_snapshot(&meta, bytes).await.unwrap();
        assert_eq!(fresh.catalog_snapshot().route_key_to_scope.len(), 13);

        // Raft 0.10 accepts the log, vote and snapshot positions as they are.
        let config = Arc::new(Config::default().validate().unwrap());
        let network = InMemoryRaftNodeNetwork {
            from: 1,
            hub: InMemoryRaftNetworkHub::new(),
        };
        let raft = Raft::new(1, config, network, store.clone(), store.clone())
            .await
            .unwrap();
        let metrics = raft
            .wait(Some(Duration::from_secs(5)))
            .applied_index(Some(22), "replayed 0.9 state")
            .await
            .unwrap();
        assert_eq!(metrics.last_log_index, Some(22));
        assert_eq!(metrics.snapshot, Some(log_id(1, 15)));
        assert_eq!(metrics.purged, Some(log_id(1, 15)));
        assert_eq!(
            metrics.membership_config.voter_ids().collect::<Vec<_>>(),
            [1, 2, 3]
        );
        raft.trigger().snapshot().await.unwrap();
        raft.wait(Some(Duration::from_secs(5)))
            .snapshot(log_id(1, 22), "snapshot in the 0.10 format")
            .await
            .unwrap();
        raft.shutdown().await.unwrap();

        // The rewritten image opens again, now without 0.9 snapshot IDs.
        let reopened = RaftDisk::open_store(path, true).unwrap();
        let state = reopened.inner.read();
        assert_eq!(
            state.current_snapshot.as_ref().map(|(m, _)| m.last_log_id),
            Some(Some(log_id(1, 22)))
        );
        assert_eq!(state.catalog, store.catalog_snapshot());
    }
}

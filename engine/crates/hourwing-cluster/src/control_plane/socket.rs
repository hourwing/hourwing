// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::peer_rpc::{self, PeerRpc};
use crate::product::genesis_voters;
use crate::runtime::WRITE_TRACE;
use crate::version::cluster_versions;
use hourwing_faultfs::{write_all_at, File as _, Fs, Open, RealFs};
use openraft::error::Fatal;
use openraft::raft::{
    StreamAppendError, StreamAppendResult, TransferLeaderRequest, TransferLeaderResponse,
};
use openraft::SnapshotPolicy;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

/// Raft heartbeat interval.
const RAFT_HEARTBEAT_MS: u64 = 250;
/// A follower campaigns this long after its leader's lease ends, which openraft sets to
/// `ELECTION_TIMEOUT_MAX_MS` after the last heartbeat: 2.5 to 3 seconds in all. Elections then
/// finish before the tablet leases that the failed leader granted run out.
const ELECTION_TIMEOUT_MIN_MS: u64 = 1000;
const ELECTION_TIMEOUT_MAX_MS: u64 = 1500;
/// A leader grants tablet leases only while a majority acknowledged an append it sent within
/// this window. Its successor's silence ends this window plus one lease after the newest
/// contact its voters report.
const CHECK_QUORUM_WINDOW_MS: u64 = 1000;

// Share the opt-in, bounded write-attempt sink so stderr cannot stall Raft.
// These are independent per-voter counts, not request IDs. In particular,
// concurrent handlers may reach the core in a different order.
#[derive(Debug, Default)]
struct RaftTrace {
    node: u64,
    received: AtomicU64,
    handled: AtomicU64,
    image_attempts: AtomicU64,
}

impl openraft::metrics::MetricsRecorder for RaftTrace {
    fn increment_append(&self) {
        // OpenRaft 0.10.2 calls this after handle_append_entries, before
        // running its commands. No request contents cross this boundary.
        let handled = self.handled.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::trace!(target: WRITE_TRACE, parent: None,
            node = self.node, handled, received = self.received.load(Ordering::Relaxed),
            "raft core append");
    }

    fn record_apply_batch(&self, entries: u64) {
        // A completed apply need not have written an image (e.g. a durable term blank).
        tracing::trace!(target: WRITE_TRACE, parent: None, node = self.node, entries,
            "raft apply completed");
    }

    fn increment_vote(&self) {}
    fn increment_heartbeat(&self) {}
    fn record_append_batch(&self, _: u64) {}
    fn record_write_batch(&self, _: u64) {}
    fn set_current_term(&self, _: u64) {}
    fn set_last_log_index(&self, _: u64) {}
    fn set_committed_index(&self, _: u64) {}
    fn set_applied_index(&self, _: u64) {}
    fn set_snapshot_index(&self, _: u64) {}
    fn set_purged_index(&self, _: u64) {}
    fn set_server_state(&self, _: u8) {}
}

pub(super) struct ImageTiming<'a> {
    trace: &'a RaftTrace,
    operation: &'static str,
    started: Instant,
    writer_wait_us: u64,
    pub(super) file_sync_us: Option<u64>,
    pub(super) dir_sync_us: Option<u64>,
    pub(super) checkpoint: bool,
    image_log: Option<u64>,
    image_commit: Option<u64>,
    image_applied: Option<u64>,
    persisted: Option<(u64, bool)>,
}

impl ImageTiming<'_> {
    pub(super) fn writer_acquired(&mut self) {
        self.writer_wait_us = self.started.elapsed().as_micros() as u64;
    }
}

impl Drop for ImageTiming<'_> {
    fn drop(&mut self) {
        // The store guard drops first, including on a failed publish. File
        // and directory barriers are inside persist_us, not extra time.
        let Some((persist_us, ok)) = self.persisted else {
            return;
        };
        let image_attempts = self.trace.image_attempts.fetch_add(1, Ordering::Relaxed) + 1;
        tracing::trace!(target: WRITE_TRACE, parent: None,
            node = self.trace.node, operation = self.operation, image_attempts, ok,
            image_log = self.image_log, image_commit = self.image_commit, image_applied = self.image_applied,
            writer_wait_us = self.writer_wait_us, persist_us, checkpoint = self.checkpoint,
            file_sync_us = self.file_sync_us, dir_sync_us = self.dir_sync_us,
            update_us = self.started.elapsed().as_micros() as u64,
            "raft image");
    }
}

#[cfg(not(test))]
type DiskFs = RealFs;
#[cfg(test)]
type DiskFs = hourwing_faultfs::FaultFs<RealFs>;

pub(super) struct RaftDisk {
    wal: Mutex<wal::Wal<DiskFs>>,
    failed: AtomicBool,
    trace: Option<Arc<RaftTrace>>,
}

pub(crate) fn publish(path: &Path, fs: &RealFs, bytes: &[u8]) -> io::Result<()> {
    publish_image(path, fs, bytes, None)
}

fn publish_image(
    path: &Path,
    fs: &RealFs,
    bytes: &[u8],
    mut timing: Option<&mut ImageTiming<'_>>,
) -> io::Result<()> {
    fn barrier(
        slot: Option<&mut Option<u64>>,
        sync: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        let Some(slot) = slot else { return sync() };
        let started = Instant::now();
        let result = sync();
        *slot = Some(started.elapsed().as_micros() as u64);
        result
    }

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
    barrier(timing.as_deref_mut().map(|t| &mut t.file_sync_us), || {
        file.sync_all()
    })?;
    fs.rename(&tmp, path)?;
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("state path has no parent"))?;
    barrier(timing.map(|t| &mut t.dir_sync_us), || fs.sync_dir(parent))
}

impl RaftDisk {
    #[cfg(test)]
    pub(super) fn open_store(
        path: PathBuf,
        enrolled: bool,
        versions: VersionRange,
    ) -> Result<CpRaftStore, String> {
        Self::open(path, enrolled, versions, None)
    }

    #[cfg(test)]
    pub(super) fn open_with_faults(
        fs: DiskFs,
        path: PathBuf,
        enrolled: bool,
        versions: VersionRange,
    ) -> Result<CpRaftStore, String> {
        Self::open_on(fs, path, enrolled, versions, None)
    }

    /// Opens the durable voter state at `path` for a build that runs `versions`. A voter that
    /// never enrolled starts empty. State at a cluster version the build cannot run is refused
    /// (TLA+ `Start`).
    fn open(
        path: PathBuf,
        enrolled: bool,
        versions: VersionRange,
        trace: Option<Arc<RaftTrace>>,
    ) -> Result<CpRaftStore, String> {
        let fs = RealFs::default();
        #[cfg(test)]
        let fs = DiskFs::new(fs, 0, vec![]).map_err(|e| e.to_string())?;
        Self::open_on(fs, path, enrolled, versions, trace)
    }

    fn open_on(
        fs: DiskFs,
        path: PathBuf,
        enrolled: bool,
        versions: VersionRange,
        trace: Option<Arc<RaftTrace>>,
    ) -> Result<CpRaftStore, String> {
        let (wal, inner) = wal::Wal::open(fs, path, enrolled, versions)
            .map_err(|e| format!("open raft-state.json: {e}"))?;
        let disk = Arc::new(RaftDisk {
            wal: Mutex::new(wal),
            failed: AtomicBool::new(false),
            trace,
        });
        let mut store = CpRaftStore::with_versions(versions);
        store
            .committed_mutations_atomic
            .store(inner.catalog.committed_client_mutations, Ordering::SeqCst);
        store.inner = Arc::new(RwLock::new(inner));
        store.disk = Some(disk);
        Ok(store)
    }

    pub(super) fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }
}

/// Pure read-only inspection of a `raft-state.json` file for V2 backup verification and
/// `hourwing backup-inspect`. Never writes to disk, never truncates, and never starts Raft.
pub fn inspect_raft_state_file_for_backup(
    raft_state_path: &Path,
    cluster_name: &str,
    tablets: u16,
    genesis_peers: &BTreeMap<u64, String>,
) -> Result<BackupRaftInspection, String> {
    let bytes = std::fs::read(raft_state_path)
        .map_err(|e| format!("read {}: {e}", raft_state_path.display()))?;
    let version = super::upgrade::probe_cluster_version(&bytes)
        .map_err(|e| format!("probe {}: {e}", raft_state_path.display()))?;
    let supported = cluster_versions();
    if !supported.contains(version) {
        return Err(format!(
            "raft-state.json is at cluster version {version}, unsupported by this build ({supported})"
        ));
    }
    let state: CpStoreInner = serde_json::from_slice(&bytes)
        .map_err(|e| format!("parse {}: {e}", raft_state_path.display()))?;
    inspect_cp_store_inner_for_backup(&state, cluster_name, tablets, genesis_peers)
}

impl RaftDisk {
    pub(super) fn trace_image(&self, operation: &'static str) -> Option<ImageTiming<'_>> {
        Some(ImageTiming {
            trace: self.trace.as_deref()?,
            operation,
            started: Instant::now(),
            writer_wait_us: 0,
            file_sync_us: None,
            dir_sync_us: None,
            checkpoint: false,
            image_log: None,
            image_commit: None,
            image_applied: None,
            persisted: None,
        })
    }

    pub(super) fn persist(
        &self,
        record: &Record,
        state: &CpStoreInner,
        mut timing: Option<&mut ImageTiming<'_>>,
    ) -> io::Result<()> {
        if self.is_failed() {
            return Err(io::Error::other(
                "Raft storage has stopped after a write failure",
            ));
        }
        let started = timing.as_ref().map(|_| Instant::now());
        let result = self
            .wal
            .lock()
            .persist(record, state, timing.as_deref_mut())
            .inspect_err(|_| self.failed.store(true, Ordering::Release));
        if let (Some(timing), Some(started)) = (timing, started) {
            timing.persisted = Some((started.elapsed().as_micros() as u64, result.is_ok()));
            // Image cursors, not the live apply position (the term blank can differ).
            timing.image_log = state
                .log
                .last_key_value()
                .map(|(&index, _)| index)
                .or_else(|| state.last_purged_log_id.map(|id| id.index));
            timing.image_commit = state.committed.map(|id| id.index);
            timing.image_applied = state.last_applied_log.map(|id| id.index);
        }
        result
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
    reports: Arc<election::ContactLog>,
}

/// A vote reply: the voter's response and, read after its vote was durable, the age of its
/// newest contact by a leader of an older term (TLA+ `CpFailoverElection`).
#[derive(Serialize, Deserialize)]
struct VoteReply {
    response: Result<VoteResponse<CpTypeConfig>, RaftError<CpTypeConfig>>,
    contact_age_ns: u64,
}

struct SocketConnection {
    network: SocketNetwork,
    target: u64,
    heartbeat_client: bool,
}

impl RaftNetworkFactory<CpTypeConfig> for SocketNetwork {
    type Network = SocketConnection;

    async fn new_client(&mut self, target: u64, _: &BasicNode) -> Self::Network {
        SocketConnection {
            network: self.clone(),
            target,
            heartbeat_client: false,
        }
    }

    async fn new_heartbeat_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        // Same multiplexed transport. A replication probe can also carry zero entries.
        let mut client = self.new_client(target, node).await;
        client.heartbeat_client = true;
        client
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
        let frame = self
            .network
            .rpc
            .encode_json(peer_rpc::APPEND, &req)
            .map_err(|err| Unreachable::new(&err))?;
        let started =
            tracing::event_enabled!(target: WRITE_TRACE, tracing::Level::TRACE).then(Instant::now);
        let reply = self
            .network
            .rpc
            .call_frame_async::<Result<StreamAppendResult<CpTypeConfig>, RaftError<CpTypeConfig>>>(
                self.target,
                frame,
                option.soft_ttl(),
            )
            .await;
        let timing = started.map(|start| {
            let rpc_us = start.elapsed().as_micros() as u64;
            let outcome = match &reply {
                Err(_) => "rpc_error",
                Ok(Err(_)) => "raft_error",
                Ok(Ok(Err(_))) => "rejected",
                Ok(Ok(Ok(_))) => "accepted",
            };
            (rpc_us, outcome, reply.as_ref().err().map(io::Error::kind))
        });
        let result = reply
            .map_err(|err| Unreachable::new(&err))
            .and_then(|reply| reply.map_err(|err| Unreachable::new(&err)));
        if let (Some(term), Ok(Ok(_))) = (committed_term, &result) {
            self.network.contacts.record(self.target, term, sent);
        }
        if let Some((rpc_us, outcome, io_error)) = timing {
            tracing::trace!(target: WRITE_TRACE, parent: None,
                from = self.network.rpc.id, node = self.target, heartbeat_client = self.heartbeat_client,
                term = req.vote.leader_id.term, prev = req.prev_log_id.map(|id| id.index),
                commit = req.leader_commit.map(|id| id.index), entries = req.entries.len(),
                budget_us = option.soft_ttl().as_micros() as u64,
                rpc_us, outcome, io_error = ?io_error,
                "raft append call");
        }
        Ok(result?.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        req: VoteRequest<CpTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let vote = req.vote;
        let frame = self.network.rpc.encode_json(peer_rpc::VOTE, &req);
        let reply: VoteReply = self.call(frame, option.soft_ttl()).await?;
        let response = reply.response.map_err(|err| Unreachable::new(&err))?;
        // Recorded before Raft counts the grant, so a leader always finds the reports of the
        // majority that elected it.
        if response.vote_granted && response.vote == vote {
            self.network.reports.record_report(
                vote.leader_id.term,
                self.target,
                reply.contact_age_ns,
            );
        }
        Ok(response)
    }

    async fn pre_vote(
        &mut self,
        req: VoteRequest<CpTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let vote = req.vote;
        let frame = self
            .network
            .rpc
            .encode_json(peer_rpc::PRE_VOTE, &req)
            .map_err(|err| Unreachable::new(&err))?;
        match self
            .network
            .rpc
            .call_frame_async::<Result<VoteResponse<CpTypeConfig>, RaftError<CpTypeConfig>>>(
                self.target,
                frame,
                option.soft_ttl(),
            )
            .await
        {
            Ok(reply) => Ok(reply.map_err(|err| Unreachable::new(&err))?),
            // Rolling-upgrade fallback: an older voter without PRE_VOTE (RPC 35) rejects the
            // unknown method before touching Raft; degrade to openraft's default unconditional
            // pre-vote grant so mixed-version elections still proceed.
            Err(err)
                if matches!(
                    err.to_string().as_str(),
                    "unknown peer RPC method" | "unknown Raft RPC"
                ) =>
            {
                Ok(VoteResponse::new(vote, None, true))
            }
            Err(err) => Err(Unreachable::new(&err).into()),
        }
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

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<CpTypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<CpTypeConfig>, RPCError<CpTypeConfig>> {
        let frame = self
            .network
            .rpc
            .encode_json(peer_rpc::TRANSFER_LEADER, &req);
        let reply: Result<TransferLeaderResponse<CpTypeConfig>, Fatal<CpTypeConfig>> =
            self.call(frame, option.soft_ttl()).await?;
        Ok(reply.map_err(|err| Unreachable::new(&err))?)
    }

    fn backoff(&self) -> Option<Backoff> {
        Some(Backoff::new(std::iter::repeat(Duration::from_millis(150))))
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RoutingState {
    catalog: CpReplicatedCatalog,
    /// Advisory only. This cannot grant a lease or change replica eligibility.
    #[serde(default)]
    reconfiguring: bool,
    healthy: BTreeMap<NodeId, bool>,
    watermarks: Vec<((ScopeGroupId, TabletId, NodeId), u64)>,
    leases: Vec<((TabletId, Epoch, NodeId), bool)>,
    /// How long after the leader replied every health and lease claim stays true, on the
    /// leader's clock. Zero from builds that did not report it.
    #[serde(default)]
    valid_for_ns: u64,
}

impl RoutingState {
    pub(crate) fn snapshot(&self) -> Result<RoutingTableSnapshot, ControlPlaneError> {
        self.catalog.build_routing_snapshot(&VolatileLeaderOverlay {
            default_genesis_lease_valid: false,
            heartbeat_healthy_override: self.healthy.clone(),
            watermarks: self.watermarks.iter().copied().collect(),
            primary_lease_valid: self.leases.iter().copied().collect(),
        })
    }
}

type Watermarks = Vec<ReplicaWatermark>;

#[derive(Clone)]
struct CachedLeaderRouting {
    key: LeaderRoutingKey,
    valid_until_mono: MonoInstant,
    snapshot: Arc<RoutingTableSnapshot>,
    state: Arc<RoutingState>,
    settled: bool,
}

/// Refresh a snapshot that still has a missing lease or an unhealthy replica this often, because
/// those claims can turn true at any heartbeat.
const ROUTING_RECHECK_NS: u64 = 250_000_000;
/// Refresh any snapshot at least this often, so the one in use when the leader fails stays
/// valid until a successor is elected.
const ROUTING_REFRESH_NS: u64 = 1_000_000_000;
/// After the leader could not be reached, keep serving a valid snapshot this long before trying
/// again.
const ROUTING_RETRY_NS: u64 = 100_000_000;
/// A requested refresh waits until the snapshot is at least this old, so a burst of refused
/// writes costs one fetch.
const ROUTING_MIN_REFRESH_NS: u64 = 50_000_000;
/// A routing fetch gives up early when a valid snapshot can stand in for its answer.
const ROUTING_FETCH_TIMEOUT: Duration = Duration::from_secs(1);
/// A presence announcement that takes longer than one heartbeat interval is dropped.
const PRESENCE_TIMEOUT: Duration = Duration::from_millis(900);

/// True when every primary holds a lease and every replica is healthy, so no claim in the
/// snapshot is waiting to turn true.
fn settled(snapshot: &RoutingTableSnapshot) -> bool {
    snapshot.scope_group_ids().into_iter().all(|group| {
        snapshot.group_topology(group).is_ok_and(|topology| {
            topology.tablets().iter().all(|route| {
                route.primary.healthy
                    && route.primary.read_lease_valid
                    && route.secondary.as_ref().is_none_or(|s| s.healthy)
            })
        })
    })
}

/// Converts a validity measured on the leader's clock into a duration this node may count on
/// its own clock from before it sent the request: `ns * (1 - ε) / (1 + ε)`.
fn local_validity_ns(timing: LeaseTimingConfig, leader_ns: u64) -> u64 {
    let ppm = u128::from(timing.max_drift_ppm);
    ((u128::from(leader_ns) * (1_000_000 - ppm)) / (1_000_000 + ppm)) as u64
}

/// The routing state a leader replied with, and when its claims stop holding on this node.
struct BorrowedRouting {
    fetched_at: MonoInstant,
    valid_until: MonoInstant,
    fresh_until: MonoInstant,
    state: Arc<RoutingState>,
    snapshot: Arc<RoutingTableSnapshot>,
    /// The snapshot built from a leader's own state and these claims, for that state's key.
    merged: Option<(LeaderRoutingKey, Arc<RoutingTableSnapshot>)>,
}

impl BorrowedRouting {
    fn catalog_version(&self) -> u64 {
        self.state.catalog.catalog_version
    }
}

/// A routing reply and the local time its request was sent.
struct FetchedRouting {
    sent: MonoInstant,
    state: RoutingState,
}

fn fetch_routing(
    rpc: &PeerRpc,
    target: u64,
    clock: &dyn Clock,
) -> Result<FetchedRouting, ControlPlaneError> {
    let sent = clock.now();
    let reply = rpc
        .call_bytes_with_timeout(target, peer_rpc::ROUTING, &(), ROUTING_FETCH_TIMEOUT)
        .map_err(rpc_error)?;
    let state = peer_rpc::decode_reply::<Result<RoutingState, ControlPlaneError>>(&reply)
        .map_err(|error| newer_catalog(&reply).unwrap_or_else(|| rpc_error(error)))??;
    // A catalog at a cluster version this build cannot run may route by rules it does not know,
    // even when every field still parses.
    if let Some(error) = unsupported_cluster_version(state.catalog.cluster_version) {
        return Err(error);
    }
    if state.catalog.expansion.is_some() {
        rpc.note_expansion();
    }
    if state.reconfiguring {
        rpc.note_reconfiguration();
    }
    Ok(FetchedRouting { sent, state })
}

/// The error for a routing reply whose catalog is at a cluster version this build cannot run
/// and does not parse. Gateways do not take part in raising the cluster version, so one left on
/// an older build refuses requests with this reason until it is upgraded.
pub(super) fn newer_catalog(reply: &[u8]) -> Option<ControlPlaneError> {
    use serde::de::IgnoredAny;
    #[derive(Deserialize)]
    struct Catalog {
        cluster_version: u16,
    }
    #[derive(Deserialize)]
    struct State {
        catalog: Catalog,
    }
    let reply: Result<Result<State, IgnoredAny>, IgnoredAny> =
        serde_json::from_slice(reply).ok()?;
    unsupported_cluster_version(reply.ok()?.ok()?.catalog.cluster_version)
}

fn unsupported_cluster_version(version: u16) -> Option<ControlPlaneError> {
    let runs = cluster_versions();
    (!runs.contains(version)).then(|| {
        ControlPlaneError::Internal(format!(
            "the cluster runs cluster version {version}, and this build runs cluster versions {runs}; upgrade this process"
        ))
    })
}

impl RoutingState {
    /// Adds the health, lease and watermark claims of `earlier` that this state lacks. A leader
    /// learns these only from heartbeats, so right after an election it reports nodes as down
    /// and leases as missing although the previous leader vouched for them for a while longer.
    /// Returns whether any claim was added. `earlier` may describe an older catalog, for example
    /// one from before a stopping leader moved its tablets: a lease claim names its epoch and
    /// holder and a node marked down in the catalog stays down.
    fn adopt_claims(&mut self, earlier: &RoutingState) -> bool {
        let mut adopted = false;
        for (&node, &healthy) in &earlier.healthy {
            let known = self.healthy.entry(node).or_insert(false);
            if healthy && !*known {
                *known = true;
                adopted = true;
            }
        }
        let mut leases: BTreeMap<_, _> = self.leases.iter().copied().collect();
        for &(key, valid) in &earlier.leases {
            let known = leases.entry(key).or_insert(false);
            if valid && !*known {
                *known = true;
                adopted = true;
            }
        }
        self.leases = leases.into_iter().collect();
        let mut watermarks: BTreeMap<_, _> = self.watermarks.iter().copied().collect();
        for &(key, seq) in &earlier.watermarks {
            let known = watermarks.entry(key).or_insert(0);
            *known = (*known).max(seq);
        }
        self.watermarks = watermarks.into_iter().collect();
        adopted
    }
}

#[derive(Clone, Copy, Default)]
struct RoutingGeneration {
    mutation: u64,
    refresh: u64,
}

#[derive(Default)]
struct RoutingCacheState {
    entry: Option<BorrowedRouting>,
    retry_at: MonoInstant,
    refresh_requested: bool,
    generation: RoutingGeneration,
    /// Only one remote lookup can run under `RoutingCache::refresh`.
    fetch_started: RoutingGeneration,
    /// No snapshot older than this catalog version may be served: a mutation this node made
    /// through the leader has committed it.
    min_version: u64,
}

impl RoutingCacheState {
    /// A lookup overlapping a mutation can finish for its caller, but cannot seed later
    /// lookups. A local leader lookup can also overtake a remote fetch during a handoff.
    fn publish(&mut self, mutation: u64, entry: BorrowedRouting) -> bool {
        if mutation != self.generation.mutation
            || self
                .entry
                .as_ref()
                .is_some_and(|e| e.catalog_version() > entry.catalog_version())
        {
            return false;
        }
        self.entry = Some(entry);
        true
    }

    /// The cached entry while its claims hold, whatever catalog it describes. Every claim names
    /// its node, or its tablet, epoch and holder, so it applies to a newer catalog only where that
    /// catalog still agrees.
    fn holding(&self, now: MonoInstant) -> Option<&BorrowedRouting> {
        self.entry.as_ref().filter(|e| now.0 < e.valid_until.0)
    }

    /// The cached entry while its claims hold and no mutation of this node postdates it.
    fn valid(&self, now: MonoInstant) -> Option<&BorrowedRouting> {
        self.entry
            .as_ref()
            .filter(|e| now.0 < e.valid_until.0 && e.catalog_version() >= self.min_version)
    }
}

/// Routing snapshots borrowed from the leader. The data path never waits on the leader while a
/// snapshot is valid: one caller refreshes at a time and the others keep the valid snapshot, and
/// a valid snapshot stands in when the leader cannot answer, for example during an election.
/// Safety never depends on it: storage checks epochs and its own leases on every write and read.
#[derive(Default)]
pub(crate) struct RoutingCache {
    state: Mutex<RoutingCacheState>,
    refresh: Mutex<()>,
}

impl RoutingCache {
    /// A snapshot to serve without consulting the leader: fresh, or valid while backing off
    /// after a failed fetch.
    fn fresh(&self, now: MonoInstant, applied_version: u64) -> Option<Arc<RoutingTableSnapshot>> {
        let state = self.state.lock();
        let entry = state.valid(now)?;
        let refresh_due = state.refresh_requested
            && now.0 >= entry.fetched_at.0.saturating_add(ROUTING_MIN_REFRESH_NS);
        let fresh = now.0 < entry.fresh_until.0
            && !refresh_due
            && entry.catalog_version() >= applied_version;
        (fresh || now.0 < state.retry_at.0).then(|| Arc::clone(&entry.snapshot))
    }

    fn valid(&self, now: MonoInstant) -> Option<Arc<RoutingTableSnapshot>> {
        let state = self.state.lock();
        state.valid(now).map(|e| Arc::clone(&e.snapshot))
    }

    fn begin_fetch(&self) {
        let mut cache = self.state.lock();
        cache.fetch_started = cache.generation;
    }

    /// Caches a reply, filling in claims of the previous reply that still hold.
    fn install(
        &self,
        now: MonoInstant,
        fetched: FetchedRouting,
        timing: LeaseTimingConfig,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let FetchedRouting { sent, mut state } = fetched;
        let mut valid_until = MonoInstant(
            sent.0
                .saturating_add(local_validity_ns(timing, state.valid_for_ns)),
        );
        let mut cache = self.state.lock();
        if let Some(previous) = cache.holding(now) {
            if state.adopt_claims(&previous.state) {
                valid_until = MonoInstant(valid_until.0.min(previous.valid_until.0));
            }
        }
        let snapshot = Arc::new(state.snapshot()?);
        // Refresh halfway through the validity, so a valid snapshot can stand in while the
        // refresh runs.
        let mut fresh_for_ns = (valid_until.0.saturating_sub(sent.0) / 2).min(ROUTING_REFRESH_NS);
        if !settled(&snapshot) {
            fresh_for_ns = fresh_for_ns.min(ROUTING_RECHECK_NS);
        }
        let entry = BorrowedRouting {
            fetched_at: sent,
            valid_until,
            fresh_until: MonoInstant(sent.0.saturating_add(fresh_for_ns)),
            state: Arc::new(state),
            snapshot: Arc::clone(&snapshot),
            merged: None,
        };
        let started = cache.fetch_started;
        if cache.publish(started.mutation, entry) {
            cache.retry_at = MonoInstant::ZERO;
            cache.refresh_requested = started.refresh != cache.generation.refresh;
        }
        Ok(snapshot)
    }

    fn get(
        &self,
        clock: &dyn Clock,
        applied_version: u64,
        timing: LeaseTimingConfig,
        fetch: impl FnOnce() -> Result<FetchedRouting, ControlPlaneError>,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let now = clock.now();
        if let Some(snapshot) = self.fresh(now, applied_version) {
            return Ok(snapshot);
        }
        let _refreshing = match self.refresh.try_lock() {
            Some(guard) => guard,
            None => match self.valid(clock.now()) {
                Some(snapshot) => return Ok(snapshot),
                None => self.refresh.lock(),
            },
        };
        let now = clock.now();
        if let Some(snapshot) = self.fresh(now, applied_version) {
            return Ok(snapshot);
        }
        self.begin_fetch();
        match fetch() {
            Ok(fetched) => self.install(clock.now(), fetched, timing),
            Err(err) => {
                let mut state = self.state.lock();
                // Back off from the start of the attempt, but the fetch may have outlasted
                // the claims that would let the cached snapshot stand in.
                state.retry_at = MonoInstant(now.0.saturating_add(ROUTING_RETRY_NS));
                state
                    .valid(clock.now())
                    .map(|e| Arc::clone(&e.snapshot))
                    .ok_or(err)
            }
        }
    }

    /// Fetches from the leader and never stands in with a cached snapshot, for answers that
    /// must reflect every committed catalog change, such as "this route key does not exist".
    fn fetch_now(
        &self,
        clock: &dyn Clock,
        timing: LeaseTimingConfig,
        fetch: impl FnOnce() -> Result<FetchedRouting, ControlPlaneError>,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let _refreshing = self.refresh.lock();
        self.begin_fetch();
        let fetched = fetch()?;
        self.install(clock.now(), fetched, timing)
    }

    /// Check borrowed claims only after the local leader lookup has finished.
    fn for_leader(
        &self,
        clock: &dyn Clock,
        lookup: impl FnOnce() -> Result<CachedLeaderRouting, ControlPlaneError>,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let mutation = self.state.lock().generation.mutation;
        let own = lookup();
        let now = clock.now();
        match own {
            Ok(own) if own.settled => {
                self.keep_own(now, &own, mutation);
                Ok(own.snapshot)
            }
            // A new leader learns health and leases from heartbeats. Until every node has
            // reported, claims borrowed from the previous leader that still hold fill in.
            Ok(own) => Ok(self.merge_own(now, &own).unwrap_or(own.snapshot)),
            Err(err) => self.valid(now).ok_or(err),
        }
    }

    /// The leader's own snapshot with the still valid claims of the snapshot this node borrowed
    /// from the previous leader, or `None` when there is nothing to add.
    fn merge_own(
        &self,
        now: MonoInstant,
        own: &CachedLeaderRouting,
    ) -> Option<Arc<RoutingTableSnapshot>> {
        let mut cache = self.state.lock();
        let borrowed = cache.holding(now)?;
        if let Some((key, snapshot)) = &borrowed.merged {
            if *key == own.key {
                return Some(Arc::clone(snapshot));
            }
        }
        let mut state = (*own.state).clone();
        if !state.adopt_claims(&borrowed.state) {
            return None;
        }
        let snapshot = Arc::new(state.snapshot().ok()?);
        if let Some(entry) = cache.entry.as_mut() {
            entry.merged = Some((own.key, Arc::clone(&snapshot)));
        }
        Some(snapshot)
    }

    fn request_refresh(&self) {
        let mut state = self.state.lock();
        state.generation.refresh = state.generation.refresh.wrapping_add(1);
        state.refresh_requested = true;
    }

    /// After this node committed a catalog change through the leader, no snapshot from before it
    /// may be served again. Every committed change raises the catalog version, so the next
    /// snapshot must be newer than the cached one.
    pub(super) fn expire(&self) {
        let mut state = self.state.lock();
        state.generation.mutation = state.generation.mutation.wrapping_add(1);
        state.retry_at = MonoInstant::ZERO;
        if let Some(version) = state.entry.as_ref().map(BorrowedRouting::catalog_version) {
            state.min_version = state.min_version.max(version + 1);
        }
    }

    /// Keeps a leader's own settled snapshot, so it can stand in for a valid while after this
    /// node hands off leadership. The leader issued every claim in it, so they hold until its
    /// deadline on this clock.
    fn keep_own(&self, now: MonoInstant, own: &CachedLeaderRouting, mutation: u64) {
        let mut state = self.state.lock();
        if state
            .entry
            .as_ref()
            .is_some_and(|e| Arc::ptr_eq(&e.snapshot, &own.snapshot))
        {
            return;
        }
        let entry = BorrowedRouting {
            fetched_at: now,
            valid_until: own.valid_until_mono,
            fresh_until: MonoInstant::ZERO,
            state: Arc::clone(&own.state),
            snapshot: Arc::clone(&own.snapshot),
            merged: None,
        };
        state.publish(mutation, entry);
    }
}

/// Keep the build fields at the top level for older PRESENCE readers. A node
/// still serving during shutdown advertises no term in which it accepts work.
#[derive(Clone, Serialize, Deserialize)]
struct StoragePresence {
    #[serde(flatten)]
    build: crate::version::BuildReport,
    #[serde(default)]
    placement: PlacementIntent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sync_health: Option<super::slow_disk::SyncHealthReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    disk_usage: Option<super::disk_watermarks::DiskUsageReport>,
}

/// Authenticated cluster node administration requests forwarded to the Raft leader over
/// `peer_rpc::NODE_ADMIN` (RPC 36).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(crate) enum NodeAdminRequest {
    SetDrain {
        node_id: u64,
        draining: bool,
    },
    RemoveNode {
        node_id: u64,
    },
    /// Legacy ambiguous voter relocation without `(M0, A)` precondition token; rejected by
    /// upgraded leaders to enforce ABA protection (§6).
    RelocateVoter {
        old_voter: u64,
        new_voter: u64,
    },
    /// Side-effect-free RPC 36 capability probe (§6).
    ProbeCapabilities,
    /// Approved RPC 36 V2 voter relocation carrying explicit `(M0, A)` precondition token.
    RelocateVoterV2 {
        old_voter: u64,
        new_voter: u64,
        expected_membership_log_id: Option<CpLogId>,
        expected_voters: BTreeSet<u64>,
    },
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
enum PlacementIntent {
    #[default]
    Legacy,
    Unavailable,
    Term(u64),
}

impl StoragePresence {
    fn new(
        build: crate::version::BuildReport,
        leader_term: Option<u64>,
        leaving: bool,
        sync_health: Option<super::slow_disk::SyncHealthReport>,
        disk_usage: Option<super::disk_watermarks::DiskUsageReport>,
    ) -> Self {
        Self {
            build,
            placement: match leader_term {
                Some(term) if !leaving => PlacementIntent::Term(term),
                _ => PlacementIntent::Unavailable,
            },
            sync_health,
            disk_usage,
        }
    }
}

impl PlacementIntent {
    fn record(self, vol: &mut LeaderVolatileMemory, node: NodeId, at: MonoInstant, detect: u64) {
        let term = match self {
            Self::Term(term) => {
                vol.reconcile_departure(node, term, at, detect);
                Some(term)
            }
            Self::Unavailable => None,
            // Older senders cannot echo the term. Require a real announcement
            // received after every pre-election observation has aged out.
            Self::Legacy if at.0.saturating_sub(vol.elected_at.0) > detect => {
                Some(vol.observed_leader_term)
            }
            Self::Legacy => None,
        };
        vol.record_placement_presence(node, term, at);
    }
}

pub(crate) struct SocketControlPlane {
    pub(crate) voter: OpenRaftVoterHandle,
    pub(super) rpc: PeerRpc,
    local_disk: Arc<super::disk_watermarks::LocalDiskState>,
    leaving: AtomicBool,
    pub(super) dead_node_delay_ns: u64,
    /// Serializes planning passes on the leader and remembers what it last logged.
    pub(super) planning: Mutex<super::repair::PlannerLog>,
    pub(crate) handoff_ready: tokio::sync::Notify,
    pub(crate) handoff_pending: tokio::sync::Notify,
    /// Nonzero only while a planner is waiting for the final installed pair.
    pub(super) install_wait_term: AtomicU64,
    pub(super) coverage_batch: super::repair::CoverageBatch,
    route_key_shared_k: BTreeMap<String, u16>,
    leader_routing_cache: Mutex<Option<CachedLeaderRouting>>,
    pub(super) routing_cache: RoutingCache,
}

impl CpRaftStore {
    pub(super) fn durable_image(&self) -> Result<Vec<u8>, String> {
        let disk = self.disk.as_ref().ok_or("no durable Raft store")?;
        let check = || {
            if disk.is_failed() {
                return Err("Raft storage has stopped after a write failure".to_owned());
            }
            if let Some(reason) = self.incompatibility() {
                return Err(reason);
            }
            Ok(())
        };
        check()?;
        // Publication follows the durability barrier. Take one view even if a writer
        // is flushing the next batch, then release the lock before encoding it.
        let mut image = self.inner.read().clone();
        image.last_applied_log = image.durable_applied();
        let bytes = serde_json::to_vec(&image).map_err(|e| e.to_string())?;
        check()?;
        Ok(bytes)
    }
}

impl SocketControlPlane {
    /// Exports a single durable voter image in the V2 archive format. The caller
    /// still has to check the archived cut against the frozen cluster barrier.
    pub(crate) fn durable_raft_image_for_backup(&self) -> Result<Vec<u8>, String> {
        self.voter.store.durable_image()
    }

    pub(crate) fn open(
        rpc: PeerRpc,
        clock: Arc<dyn Clock>,
        path: PathBuf,
        enrolled: bool,
        route_key_shared_k: BTreeMap<String, u16>,
        dead_node_delay_ns: u64,
        local_disk: Arc<super::disk_watermarks::LocalDiskState>,
    ) -> Result<Arc<Self>, String> {
        let disk_config = local_disk.snapshot().0;
        let trace =
            tracing::event_enabled!(target: WRITE_TRACE, tracing::Level::TRACE).then(|| {
                Arc::new(RaftTrace {
                    node: rpc.id,
                    ..Default::default()
                })
            });
        let store = RaftDisk::open(path, enrolled, cluster_versions(), trace.clone())?;
        let lease_timing = LeaseTimingConfig::default();
        let config = Arc::new(
            Config {
                cluster_name: "hourwing-tablet".into(),
                heartbeat_interval: RAFT_HEARTBEAT_MS,
                election_timeout_min: ELECTION_TIMEOUT_MIN_MS,
                election_timeout_max: ELECTION_TIMEOUT_MAX_MS,
                // A full snapshot is one RPC; it must finish within three quarters of this.
                install_snapshot_timeout: 10_000,
                snapshot_policy: SnapshotPolicy::LogsSinceLast(16),
                max_in_snapshot_log_to_keep: 0,
                replication_lag_threshold: 32,
                purge_batch_size: 1,
                enable_pre_vote: Some(true),
                ..Config::default()
            }
            .validate()
            .map_err(|e| e.to_string())?,
        );
        let executor = Arc::new(DedicatedRaftExecutor::new().map_err(|e| e.to_string())?);
        let contacts = QuorumContacts::default();
        let reports = Arc::new(election::ContactLog::new(clock.clone(), lease_timing));
        let net = SocketNetwork {
            rpc: rpc.clone(),
            clock: clock.clone(),
            contacts: contacts.clone(),
            reports: reports.clone(),
        };
        let (log, sm) = (store.clone(), store.clone());
        let id = rpc.id;
        // The genesis peers fix the voters: three, or node 1 alone in single-node mode.
        let voters = genesis_voters(rpc.peers.len()).to_vec();
        let founding_peers: BTreeSet<u64> = rpc.peers.keys().copied().collect();
        let raft = executor
            .run_sync(async move {
                let raft = Raft::new(id, config, net, log, sm).await;
                if let (Ok(raft), Some(trace)) = (&raft, trace) {
                    // Registration only enqueues the recorder. It must not gate startup.
                    let _ = raft.set_metrics_recorder(Some(trace)).await;
                }
                raft
            })
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        Ok(Arc::new(Self {
            voter: OpenRaftVoterHandle {
                voter_id: NodeId(id),
                genesis_voters: voters,
                founding_peers,
                metadata_reconcile_hook: Arc::new(RwLock::new(None)),
                raft,
                store,
                quorum_source: QuorumSource::Socket(contacts),
                clock,
                lease_timing,
                quorum_lease_window_ns: CHECK_QUORUM_WINDOW_MS * 1_000_000,
                volatile: Arc::new(Mutex::new(LeaderVolatileMemory::new())),
                executor,
                contacts: reports,
                presence: election::Presence::default(),
                slow_disk: super::slow_disk::SlowDiskMonitor::default(),
                disk_watermarks: super::disk_watermarks::DiskWatermarkMonitor::new(disk_config),
                backup_admission: Arc::default(),
                member_ops_gate: Arc::default(),
                version_gate: Arc::default(),
            },
            rpc,
            local_disk,
            leaving: AtomicBool::new(false),
            dead_node_delay_ns,
            planning: Mutex::new(Default::default()),
            handoff_ready: tokio::sync::Notify::new(),
            handoff_pending: tokio::sync::Notify::new(),
            install_wait_term: AtomicU64::new(0),
            coverage_batch: Default::default(),
            route_key_shared_k,
            leader_routing_cache: Mutex::new(None),
            routing_cache: RoutingCache::default(),
        }))
    }

    pub(crate) fn set_metadata_reconcile_hook(&self, hook: super::MetadataReconcileHook) {
        *self.voter.metadata_reconcile_hook.write() = Some(hook);
    }

    pub(crate) fn begin_backup_barrier(
        &self,
        owner: &str,
        lease: Duration,
    ) -> Result<(u64, CpLogId), ControlPlaneError> {
        self.voter.begin_backup_barrier(owner, lease)
    }

    pub(crate) fn verify_backup_barrier(
        &self,
        owner: &str,
        expected_term: u64,
        expected_l: CpLogId,
    ) -> Result<CpLogId, ControlPlaneError> {
        self.voter
            .verify_backup_barrier(owner, expected_term, expected_l)
    }

    pub(crate) fn release_backup_barrier(&self, owner: &str) -> bool {
        self.voter.release_backup_barrier(owner)
    }

    pub(crate) fn wait_applied_log(
        &self,
        target: CpLogId,
        deadline: Instant,
    ) -> Result<(), String> {
        self.voter.wait_applied_log(target, deadline)
    }

    pub(crate) fn local_backup_inspection(
        &self,
        cluster_name: &str,
        tablets: u16,
        genesis_peers: &BTreeMap<u64, String>,
    ) -> Result<super::BackupRaftInspection, String> {
        self.voter
            .local_backup_inspection(cluster_name, tablets, genesis_peers)
    }

    pub(crate) fn current_leader(&self) -> Option<u64> {
        self.voter.raft_metrics().current_leader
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
            // Extra storage nodes follow the catalog but cannot vote or extend a quorum lease.
            let voters = self.voter.genesis_voters.iter().copied().collect();
            let membership = openraft::Membership::new(vec![voters], members)
                .map_err(|e| format!("initial Raft membership: {e}"))?;
            self.voter
                .raft
                .initialize(membership)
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
        // Mutual TLS proves `node-<from>` (strictly excluding gateways). Allow any known
        // cluster storage peer so newly promoted voters can immediately vote/append across
        // joint-consensus transitions even before every peer applies the membership log entry.
        if from == peer_rpc::GATEWAY_SENDER_ID || !self.rpc.addresses().contains_key(&from) {
            return Err("Raft sender must be an authenticated storage peer".into());
        }
        let raft = &self.voter.raft;
        let bytes = match method {
            peer_rpc::VOTE => {
                let req: VoteRequest<CpTypeConfig> = parse(body)?;
                if req.vote.leader_id.node_id != from {
                    return Err("vote sender mismatch".into());
                }
                let term = req.vote.leader_id.term;
                // Raft replies once the vote is durable, so the report is read after it.
                let response = raft.vote(req).await;
                let contact_age_ns = self.voter.vote_report(term);
                peer_rpc::reply(Ok(VoteReply {
                    response,
                    contact_age_ns,
                }))
            }
            peer_rpc::APPEND => {
                let timing = self
                    .voter
                    .store
                    .disk
                    .as_ref()
                    .and_then(|d| d.trace.as_deref())
                    .map(|trace| (trace, Instant::now()));
                // A build reads every entry of the cluster versions it runs; entries it cannot
                // read come from a newer format, so it stops instead of falling behind.
                let req: AppendEntriesRequest<CpTypeConfig> = parse(body).map_err(|e| {
                    self.voter
                        .store
                        .stop_incompatible(format!(
                            "node {from} sent Raft entries this build cannot read ({e}); start a build that runs the cluster version in force"
                        ))
                        .to_string()
                })?;
                if req.vote.leader_id.node_id != from {
                    return Err("append sender mismatch".into());
                }
                // Recorded before Raft can accept the append, whose acknowledgement lets the
                // sender count this voter in its check-quorum.
                self.voter.contacts.touch(req.vote.leader_id.term);
                let arrival = timing.map(|(trace, started)| {
                    let received = trace.received.fetch_add(1, Ordering::Relaxed) + 1;
                    tracing::trace!(target: WRITE_TRACE, parent: None,
                        from, node = trace.node, received, handled = trace.handled.load(Ordering::Relaxed),
                        term = req.vote.leader_id.term, prev = req.prev_log_id.map(|id| id.index),
                        commit = req.leader_commit.map(|id| id.index), entries = req.entries.len(),
                        prepare_us = started.elapsed().as_micros() as u64,
                        "raft append received");
                    (trace, received, Instant::now())
                });
                // The conflict hint is dropped; the leader then finds the match by search.
                let result = raft
                    .append_entries(req)
                    .await
                    .map(|append| append.map_err(StreamAppendError::from));
                if let Some((trace, received, started)) = arrival {
                    // Includes the core queue and response wakeup. The image events
                    // are node-local, not necessarily work done for this request.
                    tracing::trace!(target: WRITE_TRACE, parent: None,
                        from, node = trace.node, received, handled = trace.handled.load(Ordering::Relaxed),
                        raft_us = started.elapsed().as_micros() as u64,
                        accepted = matches!(&result, Ok(Ok(_))), "raft append returned");
                }
                peer_rpc::reply(Ok(result))
            }
            peer_rpc::SNAPSHOT => {
                let (vote, snapshot) = decode_snapshot(body)?;
                if vote.leader_id.node_id != from {
                    return Err("snapshot sender mismatch".into());
                }
                peer_rpc::reply(Ok(raft.install_full_snapshot(vote, snapshot).await))
            }
            peer_rpc::TRANSFER_LEADER => {
                let req: TransferLeaderRequest<CpTypeConfig> = parse(body)?;
                if req.from_leader().leader_id.node_id != from {
                    return Err("transfer sender mismatch".into());
                }
                peer_rpc::reply(Ok(raft.handle_transfer_leader(req).await))
            }
            peer_rpc::PRE_VOTE => {
                let req: VoteRequest<CpTypeConfig> = parse(body)?;
                if req.vote.leader_id.node_id != from {
                    return Err("pre-vote sender mismatch".into());
                }
                // Pre-vote is side-effect free: never mutates durable votes or contact logs.
                peer_rpc::reply(Ok(raft.pre_vote(req).await))
            }
            _ => return Err("unknown Raft RPC".into()),
        };
        bytes.map_err(|e| e.to_string())
    }

    /// Hands Raft leadership to the voter whose log is furthest along before this process
    /// stops, so the cluster does not wait out an election timeout. Returns once another voter
    /// leads, or after `timeout`.
    pub(crate) async fn hand_off_leadership(&self, timeout: Duration) -> Option<u64> {
        let raft = &self.voter.raft;
        let me = self.rpc.id;
        let metrics = raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return None;
        }
        let active_voters = self.voter.active_voters();
        let target = metrics
            .replication
            .as_ref()?
            .iter()
            .filter(|(&id, _)| id != me && active_voters.contains(&id))
            .max_by_key(|(&id, matched)| (matched.map(|log| log.index), std::cmp::Reverse(id)))
            .map(|(&id, _)| id)?;
        raft.trigger().transfer_leader(target).await.ok()?;
        let moved = raft
            .wait(Some(timeout))
            .metrics(
                |m| m.current_leader.is_some() && m.current_leader != Some(me),
                "leadership moved",
            )
            .await
            .ok()?;
        moved.current_leader
    }

    pub(crate) fn begin_departure(&self) {
        self.leaving.store(true, Ordering::Release);
    }

    pub(crate) fn is_departing(&self) -> bool {
        self.leaving.load(Ordering::Acquire)
    }

    /// Returns whether the A1 dynamic quota ledger is active at the current cluster version.
    #[allow(dead_code)]
    #[inline]
    pub(crate) fn is_a1_quota_active(&self) -> bool {
        self.voter.is_a1_quota_active()
    }

    /// Linearizable read of the committed A1 quota ledger on the current Raft leader.
    pub(crate) fn read_quota_ledger_linearizable(
        &self,
    ) -> Result<(u16, Option<super::quota_ledger::CpQuotaLedger>), ControlPlaneError> {
        self.voter.read_quota_ledger_linearizable()
    }

    /// Atomically proposes an A1 quota ledger command on the Raft leader.
    pub(crate) fn propose_quota_ledger(
        &self,
        cmd: super::quota_ledger::QuotaLedgerCommand,
    ) -> Result<super::quota_ledger::QuotaLedgerReply, ControlPlaneError> {
        self.voter.propose_quota_ledger(cmd)
    }

    fn storage_presence(&self, node: NodeId, presence: StoragePresence) {
        let now = self.voter.clock.now();
        self.voter.record_build(node, presence.build);
        if let Some(health) = presence.sync_health {
            self.voter.slow_disk.record(node, now, health);
        }
        if let Some(disk) = presence.disk_usage {
            self.voter.disk_watermarks.record(node, now, disk);
        }
        presence.placement.record(
            &mut self.voter.volatile.lock(),
            node,
            now,
            self.voter.lease_timing.t_detect_ns,
        );
    }

    /// Captures local node state for the background slow-disk recovery probe scheduler.
    pub(crate) fn local_sync_probe_context(&self) -> super::slow_disk::LocalProbeContext {
        let now = self.voter.clock.now();
        let sync_health = super::slow_disk::SyncHealthReport::capture_local();
        let me = self.rpc.id;
        let is_voter = self.voter.active_voters().contains(&me);
        let disk_critical = self.local_disk.is_critical();
        let self_suspect = self.voter.slow_disk.is_suspect(me);
        let self_evacuated = {
            let state = self.voter.store.inner.read();
            let catalog = &state.catalog;
            let live_count = catalog.storage_nodes.values().filter(|&&up| up).count();
            let self_live = catalog.storage_nodes.get(&me) == Some(&true);
            let self_draining = catalog.draining_nodes.contains(&me);
            let holds_any_tablet = catalog
                .tablets
                .values()
                .any(|t| t.primary == me || t.secondary == Some(me));
            self_live
                && !self_draining
                && !disk_critical
                && live_count >= 3
                && catalog.expansion.is_none()
                && catalog.tablets.len() >= live_count
                && !holds_any_tablet
        };
        super::slow_disk::LocalProbeContext {
            now,
            sync_health,
            is_voter,
            self_suspect,
            self_evacuated,
            disk_critical,
        }
    }

    /// Tell every voter we are alive, including while handing off leadership.
    /// Sample the term before the shutdown flag so an in-flight announcement
    /// from before departure cannot volunteer us to the successor.
    pub(crate) async fn announce_presence(&self) {
        let metrics = self.voter.raft_metrics();
        let disk_usage = self.local_disk.refresh();
        let presence = StoragePresence::new(
            self.voter.build_report(),
            metrics.current_leader.map(|_| metrics.current_term),
            self.is_departing(),
            Some(super::slow_disk::SyncHealthReport::capture_local()),
            disk_usage,
        );
        self.storage_presence(NodeId(self.rpc.id), presence.clone());
        let presence = &presence;
        let voters = self.voter.active_voters();
        let calls = voters
            .into_iter()
            .filter(|&id| id != self.rpc.id)
            .map(|id| async move {
                let Ok(frame) = self.rpc.encode_json(peer_rpc::PRESENCE, presence) else {
                    return;
                };
                let _: io::Result<()> =
                    self.rpc.call_frame_async(id, frame, PRESENCE_TIMEOUT).await;
            });
        futures_util::future::join_all(calls).await;
    }

    /// Resolves once this voter knows of a leader other than `known`. A new leader counts every
    /// storage node as down until it hears from it, so heartbeats go out at once.
    pub(crate) async fn leader_change(&self, known: Option<u64>) -> Option<u64> {
        let mut metrics = self.voter.raft.metrics();
        loop {
            let leader = metrics.borrow_watched().current_leader;
            if leader.is_some() && leader != known {
                return leader;
            }
            if metrics.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }

    pub(super) fn leader(&self) -> Result<u64, ControlPlaneError> {
        self.voter
            .raft_metrics()
            .current_leader
            .ok_or(ControlPlaneError::NotLeader { leader_hint: None })
    }

    fn fetch_from_leader(&self) -> Result<FetchedRouting, ControlPlaneError> {
        let leader = self.leader()?;
        if leader == self.rpc.id {
            return Err(ControlPlaneError::NotLeader { leader_hint: None });
        }
        fetch_routing(&self.rpc, leader, self.voter.clock.as_ref())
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
            reconfiguring: false,
            healthy: overlay.heartbeat_healthy_override,
            watermarks: overlay.watermarks.into_iter().collect(),
            leases: overlay.primary_lease_valid.into_iter().collect(),
            valid_for_ns: 0,
        };
        let entry = CachedLeaderRouting {
            key,
            valid_until_mono,
            settled: settled(&snapshot),
            snapshot,
            state: Arc::new(state),
        };
        *self.leader_routing_cache.lock() = Some(entry.clone());
        Ok(entry)
    }

    /// The routing state with the time its claims stay true, capped at one local lease.
    fn routing_reply(&self) -> Result<RoutingState, ControlPlaneError> {
        let cached = self.leader_cached_routing()?;
        let now = self.voter.clock.now();
        let mut state = (*cached.state).clone();
        state.reconfiguring = self.rpc.recent_reconfiguration();
        state.valid_for_ns = cached
            .valid_until_mono
            .0
            .saturating_sub(now.0)
            .min(self.voter.lease_timing.effective_local_lease_ns());
        Ok(state)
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
        let grant = self
            .voter
            .process_heartbeat_in_memory(from, now, now, watermarks)?;
        if !watermarks.is_empty()
            && self.install_wait_term.load(Ordering::Acquire) == grant.raft_term
        {
            let vol = self.voter.volatile.lock();
            let state = self.voter.store.inner.read();
            if vol.observed_leader_term == grant.raft_term
                && state.catalog.expansion_complete()
                && vol.all_pairs_installed(&state.catalog)
                && self.install_wait_term.swap(0, Ordering::AcqRel) == grant.raft_term
            {
                self.handoff_ready.notify_one();
            }
        }
        Ok(grant)
    }

    pub(crate) fn receive_control(
        &self,
        from: u64,
        method: u8,
        body: &peer_rpc::PeerBody,
    ) -> Result<Vec<u8>, String> {
        match method {
            peer_rpc::ROUTING => {
                peer_rpc::reply(Ok(self.routing_reply())).map_err(|e| e.to_string())
            }
            peer_rpc::ENSURE_ROUTE => {
                let key: String = parse(body)?;
                peer_rpc::reply(Ok(self.leader_ensure_route(&key))).map_err(|e| e.to_string())
            }
            peer_rpc::HEARTBEAT => {
                let wm: Watermarks = parse(body)?;
                peer_rpc::reply(Ok(self.leader_heartbeat(NodeId(from), &wm)))
                    .map_err(|e| e.to_string())
            }
            peer_rpc::DEPART => {
                let departure: super::repair::Departure = parse(body)?;
                peer_rpc::reply(Ok(self.leader_departure(NodeId(from), &departure)))
                    .map_err(|e| e.to_string())
            }
            peer_rpc::COVERAGE => {
                let reports: Vec<super::repair::CoverageReport> = parse(body)?;
                peer_rpc::reply(Ok(self.leader_coverage(NodeId(from), &reports)))
                    .map_err(|e| e.to_string())
            }
            peer_rpc::PRESENCE => {
                // Liveness counts even when the build report cannot be read.
                match parse::<StoragePresence>(body) {
                    Ok(presence) => self.storage_presence(NodeId(from), presence),
                    Err(_) => self.voter.record_presence(NodeId(from)),
                }
                peer_rpc::reply(Ok(())).map_err(|e| e.to_string())
            }
            peer_rpc::NODE_ADMIN => {
                let call = body.admin.as_deref().ok_or("missing RPC 36 admission")?;
                if call.expired() {
                    return Err("peer RPC deadline exceeded".into());
                }
                let req: NodeAdminRequest = parse(body)?;
                peer_rpc::reply(Ok(self.leader_node_admin_for(req, Some(call))))
                    .map_err(|e| e.to_string())
            }
            _ => Err("unknown control-plane RPC".into()),
        }
    }

    fn leader_node_admin(
        &self,
        req: NodeAdminRequest,
    ) -> Result<serde_json::Value, ControlPlaneError> {
        self.leader_node_admin_for(req, None)
    }

    fn leader_node_admin_for(
        &self,
        req: NodeAdminRequest,
        call: Option<&peer_rpc::AdminCall>,
    ) -> Result<serde_json::Value, ControlPlaneError> {
        self.voter
            .require_leader_with_quorum(self.voter.clock.now())?;
        match req {
            NodeAdminRequest::SetDrain { node_id, draining } => {
                // Lock order (§3.1): backup_admission permit -> member_ops_gate -> state.
                let permit = self.voter.try_acquire_proposal_permit()?;
                let expired = || {
                    ControlPlaneError::QuorumUnavailable("peer RPC deadline exceeded".into())
                };
                let _member_ops = match call {
                    Some(call) => self
                        .voter
                        .member_ops_gate
                        .try_lock_until(call.deadline)
                        .ok_or_else(expired)?,
                    None => self.voter.member_ops_gate.lock(),
                };
                if call.is_some_and(peer_rpc::AdminCall::expired) {
                    return Err(expired());
                }
                let term = self
                    .voter
                    .require_leader_with_quorum(self.voter.clock.now())?;
                let expected_log_id = self.voter.ensure_applied_settled(term)?;
                if draining {
                    let now = self.voter.clock.now();
                    let blocked = {
                        let vol = self.voter.volatile.lock();
                        let state = self.voter.store.inner.read();
                        let live_nodes: BTreeSet<u64> = state
                            .catalog
                            .storage_nodes
                            .iter()
                            .filter_map(|(&id, &healthy)| {
                                if !healthy || vol.departing.contains(&NodeId(id)) {
                                    return None;
                                }
                                let seen = vol
                                    .heartbeat_seen_mono
                                    .get(&NodeId(id))
                                    .unwrap_or(&vol.elected_at);
                                (now.0.saturating_sub(seen.0)
                                    <= self.voter.lease_timing.t_detect_ns)
                                    .then_some(id)
                            })
                            .collect();
                        super::rebalance::drain_preflight_block(
                            &state.catalog,
                            node_id,
                            &self.voter.slow_disk,
                            &self.voter.disk_watermarks,
                            &live_nodes,
                            now,
                        )
                    };
                    if let Some(reason) = blocked {
                        return Err(ControlPlaneError::InvalidMutation(reason));
                    }
                }
                // ReadIndex and preflight can outlive a forwarded request. Once handed
                // to Raft, the conditional write must still run to its own outcome.
                if call.is_some_and(peer_rpc::AdminCall::expired) {
                    return Err(expired());
                }
                let reply = self.voter.propose_if_with_permit(
                    &permit,
                    term,
                    expected_log_id,
                    CpRequest::SetNodeDrain { node_id, draining },
                )?;
                match reply {
                    CpResponse::CatalogVersion(catalog_version) => {
                        let draining_nodes: Vec<u64> = self
                            .voter
                            .store
                            .inner
                            .read()
                            .catalog
                            .draining_nodes
                            .iter()
                            .copied()
                            .collect();
                        Ok(serde_json::json!({
                            "node_id": node_id,
                            "draining": draining,
                            "catalog_version": catalog_version,
                            "draining_nodes": draining_nodes,
                        }))
                    }
                    CpResponse::Rejected(reason) => Err(ControlPlaneError::InvalidMutation(reason)),
                    other => Err(ControlPlaneError::Internal(format!(
                        "unexpected SetNodeDrain response: {other:?}"
                    ))),
                }
            }
            NodeAdminRequest::RemoveNode { node_id } => self.voter.execute_remove_node(node_id),
            NodeAdminRequest::ProbeCapabilities => Ok(serde_json::json!({
                "rpc": 36,
                "relocate_voter_v2": true,
                "precondition_required": true,
                "handoff_status_separated": true,
                "recoverable_member_ops": true,
            })),
            NodeAdminRequest::RelocateVoter { .. } => Err(ControlPlaneError::InvalidMutation(
                "legacy relocate_voter without expected_membership_log_id and expected_voters precondition token is rejected; upgrade client to relocate-voter V2".into(),
            )),
            NodeAdminRequest::RelocateVoterV2 {
                old_voter,
                new_voter,
                expected_membership_log_id,
                expected_voters,
            } => {
                let Some(m0) = expected_membership_log_id else {
                    return Err(ControlPlaneError::InvalidMutation(
                        "relocate_voter_v2 requires expected_membership_log_id precondition token"
                            .into(),
                    ));
                };
                self.voter.execute_relocate_voter(
                    old_voter,
                    new_voter,
                    Some(&super::member_ops::RelocatePrecondition {
                        expected_membership_log_id: Some(m0),
                        expected_voters,
                    }),
                    call,
                )
            }
        }
    }

    fn verify_remote_rpc36_v2(&self, leader: u64) -> Result<(), ControlPlaneError> {
        let caps: Result<serde_json::Value, ControlPlaneError> = self
            .rpc
            .call(
                leader,
                peer_rpc::NODE_ADMIN,
                &NodeAdminRequest::ProbeCapabilities,
            )
            .map_err(rpc_error)?;
        let caps = caps.map_err(|err| match err {
            ControlPlaneError::NotLeader { leader_hint } => {
                ControlPlaneError::NotLeader { leader_hint }
            }
            _ => ControlPlaneError::InvalidMutation(
                "current Raft leader does not support RPC 36 RelocateVoterV2 precondition tokens; upgrade all voters before relocating".into(),
            ),
        })?;
        if caps["relocate_voter_v2"].as_bool() != Some(true) {
            return Err(ControlPlaneError::InvalidMutation(
                "current Raft leader does not advertise RPC 36 RelocateVoterV2 support; upgrade all voters before relocating".into(),
            ));
        }
        Ok(())
    }

    /// Confirms that `leader` itself has both applied its current-term entry and established
    /// fresh check-quorum majority contact (using the existing read-only `ProbeCapabilities`
    /// admin check) within `timeout` before reporting `handoff_status = "completed"`.
    fn wait_leader_quorum_ready(&self, leader: u64, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            if remaining.is_zero() {
                return false;
            }
            let probe: Result<serde_json::Value, ControlPlaneError> = if leader == self.rpc.id {
                self.leader_node_admin(NodeAdminRequest::ProbeCapabilities)
            } else {
                self.rpc
                    .call_with_timeout(
                        leader,
                        peer_rpc::NODE_ADMIN,
                        &NodeAdminRequest::ProbeCapabilities,
                        remaining,
                    )
                    .map_err(rpc_error)
                    .and_then(|inner| inner)
            };
            if probe.is_ok() {
                return Instant::now() <= deadline;
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            if remaining.is_zero() {
                return false;
            }
            std::thread::sleep(Duration::from_millis(50).min(remaining));
        }
    }

    pub(crate) fn node_admin(
        &self,
        req: NodeAdminRequest,
    ) -> Result<serde_json::Value, ControlPlaneError> {
        let leader = self.leader()?;
        let is_relocate = matches!(req, NodeAdminRequest::RelocateVoterV2 { .. });
        let mut res = if leader == self.rpc.id {
            self.leader_node_admin(req.clone())
        } else {
            if is_relocate {
                self.verify_remote_rpc36_v2(leader)?;
            }
            self.rpc
                .call(leader, peer_rpc::NODE_ADMIN, &req)
                .map_err(rpc_error)?
        }?;
        self.routing_cache.expire();
        if let NodeAdminRequest::RelocateVoterV2 {
            old_voter,
            new_voter,
            mut expected_voters,
            ..
        } = req
        {
            expected_voters.remove(&old_voter);
            expected_voters.insert(new_voter);
            if res["config_completed"] != true
                || res["applied_voter_configs"] != serde_json::json!([expected_voters])
            {
                return Err(ControlPlaneError::QuorumUnavailable(
                    "relocation reply did not confirm the target membership".into(),
                ));
            }
            // Only a departing leader delegates observation to the storage
            // ingress. Never upgrade a failed ReadIndex on a retained voter.
            let delegated =
                leader != self.rpc.id && leader == old_voter && res["handoff_status"] == "pending";
            let generation =
                serde_json::from_value(res["membership_log_id"].clone()).map_err(|_| {
                    ControlPlaneError::QuorumUnavailable(
                        "missing relocated membership log id".into(),
                    )
                })?;
            let successor = if delegated {
                self.voter
                    .wait_for_relocated_leader(expected_voters.clone(), generation)
            } else if res["handoff_status"] == "completed" {
                res["leader"]
                    .as_u64()
                    .filter(|id| expected_voters.contains(id))
            } else {
                None
            };
            res["handoff_status"] = serde_json::json!("pending");
            if let Some(id) = successor {
                res["leader"] = serde_json::json!(id);
                // The quorum probe can race another election or a second swap.
                if self.wait_leader_quorum_ready(id, Duration::from_secs(2))
                    && (!delegated
                        || OpenRaftVoterHandle::relocated_leader(
                            &self.voter.raft_metrics(),
                            &expected_voters,
                            generation,
                        ) == Some(id))
                {
                    res["handoff_status"] = serde_json::json!("completed");
                }
            }
            if delegated {
                self.routing_cache.expire();
            }
        }
        Ok(res)
    }

    pub(crate) fn is_local_draining(&self) -> bool {
        self.voter
            .store
            .inner
            .read()
            .catalog
            .draining_nodes
            .contains(&self.rpc.id)
    }

    fn status_from_state(
        &self,
        m: &openraft::RaftMetrics<CpTypeConfig>,
        now: MonoInstant,
        state: &CpStoreInner,
    ) -> serde_json::Value {
        let builds: BTreeMap<u64, serde_json::Value> = self
            .voter
            .presence
            .builds()
            .into_iter()
            .map(|(node, (at, build))| {
                let age = now.0.saturating_sub(at.0) as f64 / 1e9;
                (
                    node.0,
                    serde_json::json!({"build": build, "age_seconds": age}),
                )
            })
            .collect();
        let live_nodes: BTreeSet<u64> = state
            .catalog
            .storage_nodes
            .iter()
            .filter_map(|(&id, &up)| up.then_some(id))
            .collect();
        let slow_disk = self.voter.slow_disk.status_json(&live_nodes);
        let disk_watermarks = self.voter.disk_watermarks.status_json(&live_nodes, now);
        let draining_nodes: Vec<u64> = state.catalog.draining_nodes.iter().copied().collect();
        let removed_nodes: Vec<u64> = state.catalog.removed_nodes.iter().copied().collect();
        let blocked_reason = super::rebalance::placement_blocked_reason(
            &state.catalog,
            &self.voter.slow_disk,
            &self.voter.disk_watermarks,
            &live_nodes,
            now,
        );
        let (applied_voter_configs, membership_log_id, pending_removals, pending_handoff) =
            super::member_ops::applied_status_fields(state, m.current_leader);
        serde_json::json!({
            "leader": m.current_leader, "term": m.current_term, "applied": state.last_applied_log,
            "committed": state.committed, "vote": state.vote, "snapshot": state.current_snapshot.as_ref().map(|(m, _)| m),
            "snapshot_installs": state.snapshots_installed, "catalog_version": state.catalog.catalog_version,
            "cluster_version": state.catalog.cluster_version, "build": self.voter.build_report(),
            "builds": builds,
            "slow_disk": slow_disk,
            "disk_watermarks": disk_watermarks,
            "draining_nodes": draining_nodes,
            "removed_nodes": removed_nodes,
            "blocked_reason": blocked_reason,
            "applied_voter_configs": applied_voter_configs,
            "membership_log_id": membership_log_id,
            "pending_removals": pending_removals,
            "pending_handoff": pending_handoff,
            "members": state.last_membership.membership().voter_ids().collect::<Vec<_>>(),
            "storage_nodes": state.catalog.storage_nodes.keys().collect::<Vec<_>>(),
            "plan_metadata_present": true,
            "plan_applied_log_id": state.plan_tracker.applied_log_id,
            "plan_catalog_version": state.plan_tracker.catalog_version,
            "expansion": state.plan_tracker.expansion_status(state.catalog.expansion.as_ref()),
            "last_plan_id": state.plan_tracker.last_plan_id,
            "last_completed_plan": state.plan_tracker.last_completed_plan.as_ref().map(CompletedPlacementPlan::status),
            "plan_history": state.plan_tracker.plan_history.iter().map(CompletedPlacementPlan::status).collect::<Vec<_>>(),
            "learners": state.last_membership.membership().non_write_voter_ids().collect::<Vec<_>>(),
            "routes": state.catalog.route_key_to_scope,
        })
    }

    pub(crate) fn status(&self) -> serde_json::Value {
        let m = self.voter.raft_metrics();
        let now = self.voter.clock.now();
        let state = self.voter.store.inner.read();
        self.status_from_state(&m, now, &state)
    }

    /// Captures both `raft` status (including in-memory plan metadata) and the leader's
    /// `RoutingState` + `applied_log_id` under one `inner.read()` lock so callers get a
    /// strictly consistent `(catalog_version, applied_log_id)` snapshot without adding
    /// any serialized field to `RoutingState` or `CpReplicatedCatalog`.
    pub(crate) fn status_with_leader_routing(
        &self,
    ) -> (serde_json::Value, Option<(RoutingState, Option<CpLogId>)>) {
        let now = self.voter.clock.now();
        let leader_ok = self.voter.leader_quorum_ok(now);
        let m = self.voter.raft_metrics();
        let (raft_status, leader_snapshot) = {
            let state = self.voter.store.inner.read();
            let raft_status = self.status_from_state(&m, now, &state);
            let snap = (leader_ok && m.current_leader == Some(self.voter.voter_id.0))
                .then(|| (state.catalog.clone(), state.last_applied_log));
            (raft_status, snap)
        };
        let routing = leader_snapshot.map(|(catalog, applied_log_id)| {
            let (overlay, _, valid_until) = self
                .voter
                .build_leader_overlay_for_catalog(now, &catalog, true, true);
            let valid_for_ns = valid_until
                .0
                .saturating_sub(now.0)
                .min(self.voter.lease_timing.effective_local_lease_ns());
            let routing_state = RoutingState {
                catalog,
                reconfiguring: self.rpc.recent_reconfiguration(),
                healthy: overlay.heartbeat_healthy_override,
                watermarks: overlay.watermarks.into_iter().collect(),
                leases: overlay.primary_lease_valid.into_iter().collect(),
                valid_for_ns,
            };
            (routing_state, applied_log_id)
        });
        (raft_status, routing)
    }

    /// Resolves with the reason once the control plane stopped at a cluster version beyond this
    /// build; the process must then exit and be started with a newer build.
    pub(crate) async fn incompatible(&self) -> String {
        loop {
            if let Some(reason) = self.voter.store.incompatibility() {
                return reason;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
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
        let clock = self.voter.clock.as_ref();
        let timing = self.voter.lease_timing;
        let applied = {
            let state = self.voter.store.inner.read();
            if state.catalog.expansion.is_some() {
                self.rpc.note_expansion();
            }
            state.catalog.catalog_version
        };
        if self.voter.is_raft_leader() {
            return self
                .routing_cache
                .for_leader(clock, || self.leader_cached_routing());
        }
        self.routing_cache
            .get(clock, applied, timing, || self.fetch_from_leader())
    }

    fn invalidate_routing_cache(&self) {
        self.routing_cache.request_refresh();
    }

    fn current_routing_snapshot(
        &self,
        _: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        if self.voter.is_raft_leader() {
            return Ok(self.leader_cached_routing()?.snapshot);
        }
        let clock = self.voter.clock.as_ref();
        self.routing_cache
            .fetch_now(clock, self.voter.lease_timing, || self.fetch_from_leader())
    }

    fn local_leader_status_and_routing(
        &self,
        _: MonoInstant,
    ) -> Option<(
        Arc<RoutingTableSnapshot>,
        Option<CpLogId>,
        serde_json::Value,
    )> {
        let (raft_status, routing) = self.status_with_leader_routing();
        let (routing_state, applied_log_id) = routing?;
        let snapshot = Arc::new(routing_state.snapshot().ok()?);
        Some((snapshot, applied_log_id, raft_status))
    }

    fn ensure_route_key(&self, key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        let leader = self.leader()?;
        let scope = if leader == self.rpc.id {
            self.leader_ensure_route(key.as_str())
        } else {
            self.rpc
                .call(leader, peer_rpc::ENSURE_ROUTE, &key.as_str())
                .map_err(rpc_error)?
        }?;
        self.routing_cache.expire();
        Ok(scope)
    }

    fn process_heartbeat_in_memory(
        &self,
        node_id: NodeId,
        _: MonoInstant,
        _: MonoInstant,
        watermarks: &[ReplicaWatermark],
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
/// Discovers the current Raft leader across the configured storage peers, caches its ID and
/// borrows routing snapshots for as long as the leader vouches for them, and hops on
/// `NotLeader` hints or unreachable peers without participating in consensus or holding any
/// local disk state.
pub(crate) struct GatewayControlPlane {
    rpc: PeerRpc,
    clock: Arc<dyn Clock>,
    cached_leader: Mutex<Option<u64>>,
    routing_cache: RoutingCache,
}

impl GatewayControlPlane {
    pub(crate) fn new(rpc: PeerRpc, clock: Arc<dyn Clock>) -> Arc<Self> {
        Arc::new(Self {
            rpc,
            clock,
            cached_leader: Mutex::new(None),
            routing_cache: RoutingCache::default(),
        })
    }

    fn peer_order(&self) -> Vec<u64> {
        let addresses = self.rpc.addresses();
        let preferred = *self.cached_leader.lock();
        let mut order = Vec::with_capacity(addresses.len());
        if let Some(id) = preferred {
            if addresses.contains_key(&id) {
                order.push(id);
            }
        }
        for id in addresses.into_keys() {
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
                        if self.rpc.addresses().contains_key(&hint) && !visited.contains(&hint) {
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

    pub(crate) fn node_admin(
        &self,
        req: NodeAdminRequest,
    ) -> Result<serde_json::Value, ControlPlaneError> {
        let needs_v2_probe = matches!(req, NodeAdminRequest::RelocateVoterV2 { .. });
        let res = self.try_leader_op(|target| {
            if needs_v2_probe {
                let caps: Result<serde_json::Value, ControlPlaneError> = self
                    .rpc
                    .call(
                        target,
                        peer_rpc::NODE_ADMIN,
                        &NodeAdminRequest::ProbeCapabilities,
                    )
                    .map_err(rpc_error)?;
                let caps = caps?;
                if caps["relocate_voter_v2"].as_bool() != Some(true) {
                    return Err(ControlPlaneError::InvalidMutation(
                        "current Raft leader does not advertise RPC 36 RelocateVoterV2 support; upgrade all voters before relocating".into(),
                    ));
                }
            }
            self.rpc
                .call(target, peer_rpc::NODE_ADMIN, &req)
                .map_err(rpc_error)?
        })?;
        self.routing_cache.expire();
        Ok(res)
    }
}

impl ControlPlaneService for GatewayControlPlane {
    fn routing_snapshot(
        &self,
        _: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let clock = self.clock.as_ref();
        self.routing_cache
            .get(clock, 0, LeaseTimingConfig::default(), || {
                self.try_leader_op(|target| fetch_routing(&self.rpc, target, clock))
            })
    }

    fn invalidate_routing_cache(&self) {
        self.routing_cache.request_refresh();
    }

    fn current_routing_snapshot(
        &self,
        _: MonoInstant,
    ) -> Result<Arc<RoutingTableSnapshot>, ControlPlaneError> {
        let clock = self.clock.as_ref();
        self.routing_cache
            .fetch_now(clock, LeaseTimingConfig::default(), || {
                self.try_leader_op(|target| fetch_routing(&self.rpc, target, clock))
            })
    }

    fn ensure_route_key(&self, key: &RouteKey) -> Result<ScopeId, ControlPlaneError> {
        let scope = self.try_leader_op(|target| {
            self.rpc
                .call(target, peer_rpc::ENSURE_ROUTE, &key.as_str())
                .map_err(rpc_error)?
        })?;
        self.routing_cache.expire();
        Ok(scope)
    }

    fn process_heartbeat_in_memory(
        &self,
        _: NodeId,
        _: MonoInstant,
        _: MonoInstant,
        _: &[ReplicaWatermark],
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
    use openraft::storage::RaftLogStorageExt;
    use openraft::testing::log::{StoreBuilder, Suite};
    use openraft::type_config::TypeConfigExt;
    use openraft::StorageError;

    // Removing the active name must stop acknowledgements even while the
    // writer retains an open descriptor. Restore it before crash recovery.
    fn detach_wal(path: &Path) -> impl FnOnce() {
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let generation = manifest["generation"].as_u64().unwrap();
        let file = path.with_file_name(format!("raft-wal-{generation:020}.log"));
        let saved = path.with_extension("detached");
        std::fs::rename(&file, &saved).unwrap();
        move || std::fs::rename(&saved, &file).unwrap()
    }

    /// A fresh durable store per run of the openraft storage suite.
    struct DiskStores;

    impl StoreBuilder<CpTypeConfig, CpRaftStore, CpRaftStore, tempfile::TempDir> for DiskStores {
        async fn build(
            &self,
        ) -> Result<(tempfile::TempDir, CpRaftStore, CpRaftStore), StorageError<CpTypeConfig>>
        {
            let dir = tempfile::tempdir()
                .map_err(|e| StorageError::write(CpTypeConfig::err_from_error(&e)))?;
            let store = RaftDisk::open_store(
                dir.path().join("raft-state.json"),
                false,
                cluster_versions(),
            )
            .map_err(|e| StorageError::write(CpTypeConfig::err_from_string(e)))?;
            Ok((dir, store.clone(), store))
        }
    }

    #[tokio::test]
    async fn durable_store_passes_the_openraft_storage_suite() {
        Suite::test_all(DiskStores).await.unwrap();
    }

    fn trace_subscriber(path: &Path) -> impl tracing::Subscriber + Send + Sync {
        use tracing_subscriber::layer::SubscriberExt as _;
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::filter::Targets::new()
                    .with_target(WRITE_TRACE, tracing::Level::TRACE),
            )
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .flatten_event(true)
                    .with_writer(std::fs::File::create(path).unwrap()),
            )
    }

    #[tokio::test]
    async fn raft_append_trace_distinguishes_empty_append_commit_and_failed_storage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        // A three-voter follower with a durable vote and an applied prefix through 22.
        std::fs::write(
            &path,
            include_bytes!("testdata/openraft-0.9-raft-state.json"),
        )
        .unwrap();
        let log = dir.path().join("trace");
        let _off = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new());
        let _guard = tracing::subscriber::set_default(trace_subscriber(&log));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = PeerRpc::for_test(
            2,
            Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)])),
        );
        let clock = Arc::new(SimClock::new(SECOND));
        let control = SocketControlPlane::open(
            server.clone(),
            clock.clone(),
            path.clone(),
            true,
            BTreeMap::new(),
            super::super::repair::DEFAULT_DEAD_NODE_DELAY_NS,
            super::super::disk_watermarks::LocalDiskState::new(
                dir.path().to_owned(),
                Default::default(),
            ),
        )
        .unwrap();
        let disk = control.voter.store.disk.as_ref().unwrap();
        let trace = disk.trace.as_ref().unwrap();
        let attempts = || trace.image_attempts.load(Ordering::Relaxed);
        let mut network = SocketNetwork {
            rpc: server.with_id(1),
            clock: clock.clone(),
            contacts: QuorumContacts::default(),
            reports: Arc::new(election::ContactLog::new(
                clock.clone(),
                LeaseTimingConfig::default(),
            )),
        };
        let node = BasicNode::new(addr);
        let mut heartbeat = network.new_heartbeat_client(2, &node).await;
        let mut replication = network.new_client(2, &node).await;
        let follower = control.clone();
        let task = tokio::spawn(server.serve(listener, move |from, method, body| {
            let follower = follower.clone();
            async move { follower.receive_raft(from, method, &body).await }
        }));
        let option = || RPCOption::new(Duration::from_millis(RAFT_HEARTBEAT_MS));
        let request = |prev, committed, entries| AppendEntriesRequest {
            vote: CpVote::new_committed(1, 1),
            prev_log_id: Some(log_id(1, prev)),
            leader_commit: Some(log_id(1, committed)),
            entries,
        };
        let entry = |index| CpEntry {
            log_id: log_id(1, index),
            payload: EntryPayload::Normal(CpRequest::EnsureRouteKey {
                route_key: "privatekey".into(),
                shared_k: None,
            }),
        };
        let stale = AppendEntriesRequest {
            vote: CpVote::new_committed(0, 1),
            prev_log_id: None,
            leader_commit: None,
            entries: vec![],
        };
        assert!(matches!(
            heartbeat.append_entries(stale, option()).await.unwrap(),
            Err(openraft::raft::AppendError::HigherVote(_))
        ));
        assert!(network.contacts.0.lock().is_empty());
        assert_eq!(
            heartbeat
                .append_entries(request(22, 22, vec![]), option())
                .await
                .unwrap()
                .unwrap(),
            Some(log_id(1, 22))
        );
        assert_eq!(attempts(), 0);
        assert_eq!(
            replication
                .append_entries(request(22, 22, vec![entry(23)]), option())
                .await
                .unwrap()
                .unwrap(),
            Some(log_id(1, 23))
        );
        assert_eq!(attempts(), 1);
        assert_eq!(
            control.voter.store.inner.read().last_applied_log,
            Some(log_id(1, 22))
        );

        // An empty append can advance commit. Wait for the actual SM worker,
        // independently of when the follower's append reply arrived.
        let acknowledged = clock.advance_ms(1);
        assert_eq!(
            heartbeat
                .append_entries(request(23, 23, vec![]), option())
                .await
                .unwrap()
                .unwrap(),
            Some(log_id(1, 23))
        );
        control
            .voter
            .raft
            .wait(Some(Duration::from_secs(5)))
            .applied_index(Some(23), "committed route")
            .await
            .unwrap();
        assert_eq!(attempts(), 3);
        let image: CpStoreInner =
            serde_json::from_slice(&control.durable_raft_image_for_backup().unwrap()).unwrap();
        assert_eq!(image.last_applied_log, Some(log_id(1, 23)));
        assert_eq!(image.committed, image.last_applied_log);
        assert!(image.catalog.route_key_to_scope.contains_key("privatekey"));
        assert!(control
            .voter
            .store
            .catalog_snapshot()
            .route_key_to_scope
            .contains_key("privatekey"));
        clock.advance_ms(1);
        assert!(heartbeat
            .append_entries(request(24, 23, vec![]), option())
            .await
            .unwrap()
            .is_err());
        assert_eq!(attempts(), 3);

        let restore = detach_wal(&path);
        assert!(replication
            .append_entries(request(23, 23, vec![entry(24)]), option())
            .await
            .is_err());
        assert!(disk.is_failed());
        restore();
        assert!(control.durable_raft_image_for_backup().is_err());
        assert_eq!(attempts(), 4);
        assert_eq!(trace.received.load(Ordering::Relaxed), 6);
        assert_eq!(trace.handled.load(Ordering::Relaxed), 6);
        let mut contacts = BTreeMap::new();
        network.contacts.copy_term(1, &mut contacts);
        assert_eq!(contacts.get(&2), Some(&acknowledged));
        task.abort();
        control.voter.raft.shutdown().await.unwrap();
        let reopened = RaftDisk::open_store(path, true, cluster_versions()).unwrap();
        let state = reopened.inner.read();
        assert_eq!(state.committed, Some(log_id(1, 23)));
        assert_eq!(state.last_applied_log, state.committed);
        assert!(!state.log.contains_key(&24));

        let events = std::fs::read_to_string(log).unwrap();
        assert!(!events.contains("privatekey"));
        assert_eq!(events.matches("raft append received").count(), 6);
        assert_eq!(events.matches("raft append returned").count(), 6);
        assert_eq!(events.matches("\"heartbeat_client\":true").count(), 4);
        assert_eq!(events.matches("\"heartbeat_client\":false").count(), 2);
    }

    #[tokio::test]
    async fn raft_image_trace_counts_only_attempted_barriers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        let log = dir.path().join("trace");
        let _off = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new());
        let _guard = tracing::subscriber::set_default(trace_subscriber(&log));
        let mut store = RaftDisk::open(
            path.clone(),
            false,
            cluster_versions(),
            Some(Arc::default()),
        )
        .unwrap();
        let vote = CpVote::new_committed(1, 1);
        store.save_vote(&vote).await.unwrap();
        store.save_vote(&vote).await.unwrap();
        let restore = detach_wal(&path);
        assert!(store.save_vote(&CpVote::new(2, 2)).await.is_err());
        restore();
        assert!(store.save_vote(&CpVote::new(3, 3)).await.is_err());
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));
        let events: Vec<serde_json::Value> = std::fs::read_to_string(log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["operation"], "save_vote");
        assert_eq!(events[0]["ok"], true);
        assert!(events[0]["file_sync_us"].is_u64() && events[0]["dir_sync_us"].is_null());
        assert_eq!(events[1]["ok"], false);
        assert!(events[1]["file_sync_us"].is_null() && events[1]["dir_sync_us"].is_null());
        for event in events {
            assert!(event["writer_wait_us"].is_u64() && event["persist_us"].is_u64());
        }
    }

    #[test]
    fn disk_writers_leave_the_raft_executor_free_to_receive_a_flushed_append() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        let mut store = RaftDisk::open_store(path.clone(), false, cluster_versions()).unwrap();
        let executor = DedicatedRaftExecutor::new().unwrap();
        let rt = executor.rt.as_ref().unwrap();
        let entry = |index| CpEntry {
            log_id: log_id(1, index),
            payload: EntryPayload::Normal(CpRequest::SetNodeMembership {
                node_id: 1,
                healthy: true,
            }),
        };
        // The first append's reply is already ready. Receiving it needs no store lock.
        let (tx, flushed) = CpTypeConfig::oneshot();
        rt.block_on(store.append([entry(0)], IOFlushed::signal(tx)))
            .unwrap();

        // Pin the published image. One writer must wait to upgrade after persisting,
        // the other to acquire the writer slot. Neither can finish until we release it.
        let published = store.inner.read();
        let mut log = store.clone();
        let mut builder = store.clone();
        let (entered, started) = mpsc::channel();
        let appending = entered.clone();
        let append = rt.spawn(async move {
            appending.send(()).unwrap();
            log.blocking_append([entry(1)]).await.unwrap();
        });
        let snapshot = rt.spawn(async move {
            entered.send(()).unwrap();
            builder.build_snapshot().await.unwrap();
        });
        let bound = Duration::from_secs(5);
        started.recv_timeout(bound).unwrap();
        started.recv_timeout(bound).unwrap();
        let (tx, rx) = mpsc::channel();
        let response = rt.spawn(async move {
            flushed.await.unwrap().unwrap();
            tx.send(()).unwrap();
        });
        let received = rx.recv_timeout(bound);
        assert!(!append.is_finished() && !snapshot.is_finished());
        assert_eq!(published.log.len(), 1);
        assert_eq!(published.snapshots_built, 0);
        drop(published);
        rt.block_on(append).unwrap();
        rt.block_on(snapshot).unwrap();
        rt.block_on(response).unwrap();
        received.expect("pending disk writers starved a ready Raft response");

        let reopened = RaftDisk::open_store(path, true, cluster_versions()).unwrap();
        for image in [&store, &reopened] {
            let state = image.inner.read();
            assert_eq!(state.log.get(&0), Some(&entry(0)));
            assert_eq!(state.log.get(&1), Some(&entry(1)));
            assert_eq!(state.snapshots_built, 1);
        }
    }

    #[test]
    fn readers_keep_the_last_durable_catalog_until_publication() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        let store = RaftDisk::open_store(path.clone(), false, cluster_versions()).unwrap();
        let initial = store.inner.read().catalog.catalog_version;
        let change = || {
            Record::Apply(vec![CpEntry {
                log_id: log_id(1, 1),
                payload: EntryPayload::Normal(CpRequest::EnsureRouteKey {
                    route_key: "publish".into(),
                    shared_k: None,
                }),
            }])
        };
        store
            .update(
                "apply",
                |_| {
                    assert_eq!(
                        store.inner.try_read().unwrap().catalog.catalog_version,
                        initial
                    );
                    assert!(store.inner.try_upgradable_read().is_none());
                    Ok(change())
                },
                |_, _| (),
            )
            .unwrap();
        assert_eq!(store.inner.read().catalog.catalog_version, initial + 1);
        assert!(store
            .update(
                "apply",
                |_| Err(io::Error::other("reject update")),
                |_, _| ()
            )
            .is_err());
        assert_eq!(store.inner.read().catalog.catalog_version, initial + 1);
        let reopened = RaftDisk::open_store(path, true, cluster_versions()).unwrap();
        assert_eq!(reopened.inner.read().catalog.catalog_version, initial + 1);
    }

    /// A leader's routing reply for a 3-node catalog with one tablet whose primary is node 1.
    fn routing_reply(healthy: bool, leased: bool, valid_for_ns: u64) -> RoutingState {
        let mut catalog = CpReplicatedCatalog::default();
        catalog
            .insert_tablet_spec(&SerTabletSpec {
                scope_group: 0,
                tablet_id: 1,
                slot_start: 0,
                slot_end_inclusive: SlotRange::ALL.end_inclusive,
                epoch: 1,
                primary: 1,
                secondary: Some(2),
            })
            .unwrap();
        for node in 1..=3 {
            catalog.storage_nodes.insert(node, true);
        }
        RoutingState {
            catalog,
            reconfiguring: false,
            healthy: (1..=3).map(|n| (NodeId(n), healthy)).collect(),
            watermarks: vec![((ScopeGroupId::SHARED, TabletId(1), NodeId(1)), 5)],
            leases: vec![((TabletId(1), Epoch(1), NodeId(1)), leased)],
            valid_for_ns,
        }
    }

    fn primary(snapshot: &RoutingTableSnapshot) -> ReplicaRouteState {
        snapshot
            .group_topology(ScopeGroupId::SHARED)
            .unwrap()
            .tablets()[0]
            .primary
            .clone()
    }

    const SECOND: u64 = 1_000_000_000;

    #[test]
    fn presence_keeps_build_reporting_during_departure_without_volunteering_for_placement() {
        let build = crate::version::BuildReport::new(cluster_versions());
        let mut vol = LeaderVolatileMemory::new();
        let detect = LeaseTimingConfig::default().t_detect_ns;
        let elected = MonoInstant(1);
        vol.begin_leader_term(5, elected, &election::Presence::default());
        let node = NodeId(2);
        let after = MonoInstant(elected.0 + detect + 1);
        for (term, leaving, expected) in [
            (Some(5), false, true),
            (Some(5), true, false),
            (None, false, false),
        ] {
            let message = StoragePresence::new(build.clone(), term, leaving, None, None);
            let bytes = serde_json::to_vec(&message).unwrap();
            assert_eq!(parse::<crate::version::BuildReport>(&bytes).unwrap(), build);
            let decoded: StoragePresence = parse(&bytes).unwrap();
            assert_eq!(decoded.build, build);
            decoded.placement.record(&mut vol, node, after, detect);
            assert_eq!(vol.placement_seen_mono.contains_key(&node), expected);
        }
        let legacy: StoragePresence = parse(&serde_json::to_vec(&build).unwrap()).unwrap();
        assert_eq!(legacy.build, build);
        legacy
            .placement
            .record(&mut vol, node, MonoInstant(elected.0 + detect), detect);
        vol.observe_heartbeat(node, after, &[]);
        assert!(!vol.placement_seen_mono.contains_key(&node));
        legacy.placement.record(&mut vol, node, after, detect);
        assert_eq!(vol.placement_seen_mono[&node], after);
    }

    #[test]
    fn a_late_departure_needs_a_new_heartbeat_and_explicit_term_offer_to_clear() {
        use crate::control_plane::repair::Departure;

        let catalog = routing_reply(true, true, SECOND).catalog;
        let mut vol = LeaderVolatileMemory::new();
        let detect = LeaseTimingConfig::default().t_detect_ns;
        vol.begin_leader_term(5, MonoInstant(1), &election::Presence::default());
        let node = NodeId(1);
        let leader = NodeId(3);
        let leaving = Departure {
            leaving: true,
            confirmation: None,
            revoked: vec![(0, 1, 1)],
        };
        assert!(vol.record_departure(&catalog, node, &leaving, MonoInstant(2), leader));
        vol.record_departure(
            &catalog,
            node,
            &Departure::default(),
            MonoInstant(3),
            leader,
        );
        vol.observe_heartbeat(node, MonoInstant(4), &[]);
        PlacementIntent::Term(5).record(&mut vol, node, MonoInstant(4), detect);
        assert!(vol.up_nodes(&catalog, MonoInstant(4), detect).contains(&1));
        let late = Departure {
            leaving: true,
            confirmation: None,
            revoked: vec![],
        };
        assert!(vol.record_departure(&catalog, node, &late, MonoInstant(5), leader));
        let limit = MonoInstant(5 + detect);
        let after = MonoInstant(limit.0 + 1);
        PlacementIntent::Term(5).record(&mut vol, node, after, detect);
        assert!(vol.departing.contains(&node));
        vol.observe_heartbeat(node, limit, &[]);
        PlacementIntent::Term(5).record(&mut vol, node, limit, detect);
        for intent in [
            PlacementIntent::Term(4),
            PlacementIntent::Unavailable,
            PlacementIntent::Legacy,
        ] {
            intent.record(&mut vol, node, after, detect);
            assert!(vol.departing.contains(&node));
            assert!(!vol.up_nodes(&catalog, after, detect).contains(&1));
        }
        PlacementIntent::Term(5).record(&mut vol, node, after, detect);
        assert!(vol.up_nodes(&catalog, after, detect).contains(&1));
        assert!(!vol.renew_primary_lease(TabletId(1), node, Epoch(1), after));
    }

    #[test]
    fn reconfiguration_is_advisory_even_for_an_unhealthy_or_unleased_primary() {
        let mut reply = routing_reply(false, false, SECOND);
        reply.reconfiguring = true;
        let current: RoutingState =
            serde_json::from_slice(&serde_json::to_vec(&reply).unwrap()).unwrap();
        assert!(current.reconfiguring);
        assert!(!primary(&current.snapshot().unwrap()).read_lease_valid);
        let mut legacy = serde_json::to_value(&current).unwrap();
        legacy.as_object_mut().unwrap().remove("reconfiguring");
        let previous: RoutingState = serde_json::from_value(legacy).unwrap();
        assert!(!previous.reconfiguring);
        assert!(!primary(&previous.snapshot().unwrap()).read_lease_valid);
    }

    #[test]
    fn routing_cache_stands_in_for_an_unreachable_leader_until_its_claims_end() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        let cache = RoutingCache::default();
        let fetches = AtomicU64::new(0);
        let reply = || {
            fetches.fetch_add(1, Ordering::SeqCst);
            Ok(FetchedRouting {
                sent: clock.now(),
                state: routing_reply(true, true, 4 * SECOND),
            })
        };
        let down = || {
            fetches.fetch_add(1, Ordering::SeqCst);
            Err(ControlPlaneError::QuorumUnavailable("leader down".into()))
        };
        assert!(primary(&cache.get(&clock, 0, timing, reply).unwrap()).read_lease_valid);
        clock.advance_ns(ROUTING_REFRESH_NS - 1);
        cache.get(&clock, 0, timing, down).unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        // Later a fetch is due; when it fails, the valid snapshot stands in, and the cache
        // waits before asking again.
        clock.advance_ns(1);
        assert!(primary(&cache.get(&clock, 0, timing, down).unwrap()).read_lease_valid);
        cache.get(&clock, 0, timing, down).unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        clock.advance_ns(ROUTING_RETRY_NS);
        cache.get(&clock, 0, timing, down).unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
        // The leader vouched for 4 s on its clock, which is less here after drift.
        clock.advance_ns(4 * SECOND - ROUTING_REFRESH_NS - ROUTING_RETRY_NS - SECOND / 10);
        cache.get(&clock, 0, timing, down).unwrap();
        clock.advance_ns(SECOND / 10);
        assert!(cache.get(&clock, 0, timing, down).is_err());
    }

    #[test]
    fn routing_cache_checks_expiry_when_a_refresh_fails() {
        for elapsed_ns in [1, 2, 3] {
            let (cache, clock, timing) = routing_cache_before_expiry();
            let started = clock.now();
            let previous = cache.valid(started).unwrap();
            let error = ControlPlaneError::QuorumUnavailable("refresh failed".into());
            let result = cache.get(&clock, 0, timing, || {
                assert_eq!(clock.now(), started);
                clock.advance_ns(elapsed_ns);
                Err(error.clone())
            });
            assert_eq!(clock.now().0, started.0 + elapsed_ns);
            assert_eq!(cache.state.lock().retry_at.0, started.0 + ROUTING_RETRY_NS);
            // At the pre-fetch time the same cache would still serve all three cases.
            assert!(cache.valid(started).is_some());
            if elapsed_ns == 1 {
                assert!(Arc::ptr_eq(&result.unwrap(), &previous));
            } else {
                assert_eq!(result.unwrap_err(), error);
                assert!(cache.valid(clock.now()).is_none());
            }
        }
    }

    /// A settled snapshot due for refresh, two nanoseconds before its exclusive deadline.
    fn routing_cache_before_expiry() -> (RoutingCache, SimClock, LeaseTimingConfig) {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        let cache = RoutingCache::default();
        cache
            .get(&clock, 0, timing, || {
                Ok(FetchedRouting {
                    sent: clock.now(),
                    state: routing_reply(true, true, SECOND),
                })
            })
            .unwrap();
        clock.advance_ns(local_validity_ns(timing, SECOND) - 2);
        (cache, clock, timing)
    }

    #[test]
    fn routing_cache_installs_a_successful_refresh_without_expired_claims() {
        let (cache, clock, timing) = routing_cache_before_expiry();
        let version = cache.valid(clock.now()).unwrap().catalog_version() + 1;
        let refreshed = cache
            .get(&clock, 0, timing, || {
                let sent = clock.now();
                clock.advance_ns(2);
                let mut state = routing_reply(false, false, SECOND);
                state.catalog.catalog_version = version;
                Ok(FetchedRouting { sent, state })
            })
            .unwrap();
        assert_eq!(refreshed.catalog_version(), version);
        let p = primary(&refreshed);
        assert!(!p.healthy && !p.read_lease_valid);
        let hit = cache
            .get(&clock, version, timing, || panic!("fresh snapshot"))
            .unwrap();
        assert!(Arc::ptr_eq(&hit, &refreshed));
    }

    #[test]
    fn routing_cache_rechecks_borrowed_claims_after_leader_lookup() {
        let (cache, clock, _) = routing_cache_before_expiry();
        let state = routing_reply(false, false, SECOND);
        let own = CachedLeaderRouting {
            key: LeaderRoutingKey {
                term: 2,
                last_applied_index: 1,
                catalog_version: state.catalog.catalog_version,
                volatile_gen: 0,
            },
            valid_until_mono: MonoInstant(clock.now().0 + SECOND),
            snapshot: Arc::new(state.snapshot().unwrap()),
            state: Arc::new(state),
            settled: false,
        };
        let error = ControlPlaneError::NotLeader {
            leader_hint: Some(NodeId(2)),
        };
        let fallback = cache.for_leader(&clock, || Err(error.clone())).unwrap();
        let merged = cache.for_leader(&clock, || Ok(own.clone())).unwrap();
        assert!(primary(&fallback).read_lease_valid);
        assert!(primary(&merged).read_lease_valid);
        clock.advance_ns(2);
        assert_eq!(
            cache.for_leader(&clock, || Err(error.clone())).unwrap_err(),
            error
        );
        let current = cache.for_leader(&clock, || Ok(own.clone())).unwrap();
        assert!(Arc::ptr_eq(&current, &own.snapshot));
    }

    #[test]
    fn routing_cache_fills_a_new_leaders_reply_with_claims_that_still_hold() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        let cache = RoutingCache::default();
        let fetch = |state: RoutingState| {
            let sent = clock.now();
            move || Ok(FetchedRouting { sent, state })
        };
        cache
            .get(
                &clock,
                0,
                timing,
                fetch(routing_reply(true, true, 5 * SECOND)),
            )
            .unwrap();
        // A new leader has heard no heartbeat yet: every node down, no lease.
        clock.advance_ns(3 * SECOND);
        cache.request_refresh();
        let merged = cache
            .get(
                &clock,
                0,
                timing,
                fetch(routing_reply(false, false, 5 * SECOND)),
            )
            .unwrap();
        let p = primary(&merged);
        assert!(p.healthy && p.read_lease_valid && p.committed_seq == TabletSeq(5));
        // The adopted claims end when the earlier leader's would have.
        let earlier_end = 10 * SECOND + local_validity_ns(timing, 5 * SECOND);
        clock.advance_ns(earlier_end - clock.now().0 - 1);
        cache.request_refresh();
        let still = cache
            .get(&clock, 0, timing, || {
                Err(ControlPlaneError::QuorumUnavailable("election".into()))
            })
            .unwrap();
        assert!(primary(&still).read_lease_valid);
        clock.advance_ns(1);
        let own = cache
            .get(
                &clock,
                0,
                timing,
                fetch(routing_reply(false, false, 5 * SECOND)),
            )
            .unwrap();
        assert!(!primary(&own).healthy && !primary(&own).read_lease_valid);
    }

    #[test]
    fn routing_cache_adopts_holding_claims_across_catalog_versions_only_where_they_apply() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        let cache = RoutingCache::default();
        let fetch = |state: RoutingState| {
            let sent = clock.now();
            move || Ok(FetchedRouting { sent, state })
        };
        cache
            .get(
                &clock,
                0,
                timing,
                fetch(routing_reply(true, true, 5 * SECOND)),
            )
            .unwrap();
        // A stopping leader moved other tablets, then a new leader that has heard no heartbeat
        // yet answers with a newer catalog: the earlier claims still hold.
        let mut newer = routing_reply(false, false, 5 * SECOND);
        newer.catalog.catalog_version += 1;
        cache.expire();
        let snapshot = cache.get(&clock, 0, timing, fetch(newer.clone())).unwrap();
        assert!(primary(&snapshot).healthy && primary(&snapshot).read_lease_valid);

        // A lease claim never carries over to another epoch, and a node the catalog marks down
        // stays down.
        let mut moved = newer.clone();
        moved.catalog.catalog_version += 1;
        let t = moved.catalog.tablets.get_mut(&(0, 1)).unwrap();
        t.epoch += 1;
        t.allocated_epoch += 1;
        cache.expire();
        let snapshot = cache.get(&clock, 0, timing, fetch(moved)).unwrap();
        assert!(primary(&snapshot).healthy && !primary(&snapshot).read_lease_valid);
        let mut down = newer.clone();
        down.catalog.catalog_version += 3;
        down.catalog.storage_nodes.insert(1, false);
        cache.expire();
        let snapshot = cache.get(&clock, 0, timing, fetch(down)).unwrap();
        assert!(!primary(&snapshot).healthy && !primary(&snapshot).read_lease_valid);

        // Once the earlier claims end, nothing is adopted.
        clock.advance_ns(5 * SECOND);
        newer.catalog.catalog_version += 4;
        cache.expire();
        let snapshot = cache.get(&clock, 0, timing, fetch(newer)).unwrap();
        assert!(!primary(&snapshot).healthy && !primary(&snapshot).read_lease_valid);
    }

    #[test]
    fn routing_cache_never_serves_a_snapshot_older_than_a_committed_mutation() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        let cache = RoutingCache::default();
        let old = routing_reply(true, true, 5 * SECOND);
        let version = old.catalog.catalog_version;
        let sent = clock.now();
        cache
            .get(&clock, 0, timing, || {
                Ok(FetchedRouting { sent, state: old })
            })
            .unwrap();
        // This node registered a route key through the leader.
        cache.expire();
        // The leader is now unreachable: the older snapshot must not stand in.
        let down = || Err(ControlPlaneError::QuorumUnavailable("leader down".into()));
        assert!(cache.get(&clock, 0, timing, down).is_err());
        assert!(cache.valid(clock.now()).is_none());
        // A reply that still predates the change is installed but not served as current.
        let stale = routing_reply(true, true, 5 * SECOND);
        let sent = clock.now();
        cache
            .get(&clock, 0, timing, || {
                Ok(FetchedRouting { sent, state: stale })
            })
            .unwrap();
        assert!(cache.get(&clock, 0, timing, down).is_err());
        let mut newer = routing_reply(true, true, 5 * SECOND);
        newer.catalog.catalog_version = version + 1;
        let sent = clock.now();
        let snapshot = cache
            .get(&clock, 0, timing, || {
                Ok(FetchedRouting { sent, state: newer })
            })
            .unwrap();
        assert_eq!(snapshot.catalog_version(), version + 1);
        assert!(cache.get(&clock, 0, timing, down).is_ok());
    }

    #[test]
    fn routing_cache_does_not_repopulate_from_a_fetch_started_before_expire() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        for forced in [false, true] {
            let cache = RoutingCache::default();
            let mut state = routing_reply(true, true, 5 * SECOND);
            if forced {
                cache
                    .get(&clock, 0, timing, || {
                        Ok(FetchedRouting {
                            sent: clock.now(),
                            state: state.clone(),
                        })
                    })
                    .unwrap();
                // The reply is newer than the cached entry, yet predates our mutation.
                state.catalog.catalog_version += 1;
            }
            let in_flight = || {
                let sent = clock.now();
                cache.expire();
                Ok(FetchedRouting { sent, state })
            };
            if forced {
                cache.fetch_now(&clock, timing, in_flight)
            } else {
                cache.get(&clock, 0, timing, in_flight)
            }
            .unwrap();
            let down = || Err(ControlPlaneError::QuorumUnavailable("leader down".into()));
            assert!(cache.get(&clock, 0, timing, down).is_err());
        }
    }

    #[test]
    fn routing_cache_preserves_a_refresh_requested_during_a_fetch() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        for forced in [false, true] {
            let cache = RoutingCache::default();
            let in_flight = || {
                let sent = clock.now();
                cache.request_refresh();
                Ok(FetchedRouting {
                    sent,
                    state: routing_reply(true, true, 5 * SECOND),
                })
            };
            let first = if forced {
                cache.fetch_now(&clock, timing, in_flight)
            } else {
                cache.get(&clock, 0, timing, in_flight)
            }
            .unwrap();
            let hit = || cache.get(&clock, 0, timing, || unreachable!()).unwrap();
            assert!(Arc::ptr_eq(&first, &hit()));
            clock.advance_ns(ROUTING_MIN_REFRESH_NS);
            let next = cache
                .get(&clock, 0, timing, || {
                    let mut state = routing_reply(true, true, 5 * SECOND);
                    state.catalog.catalog_version += 1;
                    let tablet = state.catalog.tablets.get_mut(&(0, 1)).unwrap();
                    tablet.epoch += 1;
                    tablet.allocated_epoch += 1;
                    Ok(FetchedRouting {
                        sent: clock.now(),
                        state,
                    })
                })
                .unwrap();
            assert_eq!(next.catalog_version(), first.catalog_version() + 1);
            assert!(!primary(&next).read_lease_valid);
            clock.advance_ns(ROUTING_MIN_REFRESH_NS);
            assert!(Arc::ptr_eq(&next, &hit()));
        }
    }

    #[test]
    fn routing_cache_keeps_the_newer_catalog_across_leadership_changes() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        let cache = RoutingCache::default();
        let mut state = routing_reply(true, true, 5 * SECOND);
        let old = state.clone();
        state.catalog.catalog_version += 1;
        let own = CachedLeaderRouting {
            key: LeaderRoutingKey {
                term: 2,
                last_applied_index: 2,
                catalog_version: state.catalog.catalog_version,
                volatile_gen: 0,
            },
            valid_until_mono: MonoInstant(clock.now().0 + SECOND),
            snapshot: Arc::new(state.snapshot().unwrap()),
            state: Arc::new(state.clone()),
            settled: true,
        };
        cache
            .for_leader(&clock, || {
                cache.expire();
                Ok(own.clone())
            })
            .unwrap();
        assert!(cache.valid(clock.now()).is_none());

        // While a previous leader's reply is on its way, this node becomes leader.
        cache
            .get(&clock, 0, timing, || {
                let sent = clock.now();
                cache.for_leader(&clock, || Ok(own.clone()))?;
                Ok(FetchedRouting { sent, state: old })
            })
            .unwrap();
        assert!(Arc::ptr_eq(
            &cache.valid(clock.now()).unwrap(),
            &own.snapshot
        ));

        // On handoff, a forced read from the successor completes before our last local lookup.
        state.catalog.catalog_version += 1;
        let version = state.catalog.catalog_version;
        cache
            .for_leader(&clock, || {
                cache.fetch_now(&clock, timing, || {
                    Ok(FetchedRouting {
                        sent: clock.now(),
                        state,
                    })
                })?;
                Ok(own)
            })
            .unwrap();
        assert_eq!(cache.valid(clock.now()).unwrap().catalog_version(), version);
    }

    #[test]
    fn routing_cache_refreshes_for_a_newer_local_catalog_and_coalesces_requests() {
        let clock = SimClock::new(10 * SECOND);
        let timing = LeaseTimingConfig::default();
        let cache = RoutingCache::default();
        let fetches = AtomicU64::new(0);
        let reply = || {
            fetches.fetch_add(1, Ordering::SeqCst);
            Ok(FetchedRouting {
                sent: clock.now(),
                state: routing_reply(true, true, 5 * SECOND),
            })
        };
        let version = routing_reply(true, true, 0).catalog.catalog_version;
        cache.get(&clock, version, timing, reply).unwrap();
        // Requests within the minimum refresh interval share the snapshot just fetched.
        cache.request_refresh();
        cache.get(&clock, version, timing, reply).unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        clock.advance_ns(ROUTING_MIN_REFRESH_NS);
        cache.get(&clock, version, timing, reply).unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        // A catalog this node applied but the snapshot does not show forces a fetch.
        cache.get(&clock, version + 1, timing, reply).unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
    }

    fn log_id(term: u64, index: u64) -> CpLogId {
        CpLogId::new(
            openraft::impls::leader_id_adv::LeaderId { term, node_id: 1 },
            index,
        )
    }

    // Start with a real three-voter image committed and applied through T1-N1.22.
    async fn append_term_blank(path: &Path, tail: Option<CpEntry>) -> (CpRaftStore, CpEntry) {
        std::fs::write(
            path,
            include_bytes!("testdata/openraft-0.9-raft-state.json"),
        )
        .unwrap();
        let mut store = RaftDisk::open_store(path.to_owned(), true, cluster_versions()).unwrap();
        let mut index = 23;
        if let Some(entry) = tail {
            store.blocking_append([entry]).await.unwrap();
            index += 1;
        }
        let vote = CpVote::new_committed(2, 3);
        store.save_vote(&vote).await.unwrap();
        let blank = CpEntry {
            log_id: CpLogId::new(vote.leader_id, index),
            payload: EntryPayload::Blank,
        };
        store.blocking_append([blank.clone()]).await.unwrap();
        (store, blank)
    }

    #[tokio::test]
    async fn term_blank_shares_the_commit_image_but_waits_for_apply_to_publish() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        let (mut log, blank) = append_term_blank(&path, None).await;
        let mut sm = log.clone();
        let old = Some(log_id(1, 22));
        let new = Some(blank.log_id);
        let catalog = sm.catalog_snapshot();
        let reopen = || RaftDisk::open_store(path.clone(), true, cluster_versions()).unwrap();
        assert_eq!(reopen().applied_state().await.unwrap().0, old);
        log.save_committed(new).await.unwrap();
        assert_eq!(sm.applied_state().await.unwrap().0, old);
        // A crash immediately after saving the commit needs no replay of the blank.
        let mut recovered = reopen();
        assert_eq!(recovered.read_committed().await.unwrap(), new);
        assert_eq!(recovered.applied_state().await.unwrap().0, new);
        assert_eq!(recovered.catalog_snapshot(), catalog);
        {
            let guard = recovered.inner.read();
            assert_eq!(guard.plan_tracker.applied_log_id, new);
            assert_eq!(guard.plan_tracker.applied_log_id, guard.last_applied_log);
            assert_eq!(
                guard.plan_tracker.catalog_version,
                guard.catalog.catalog_version
            );
        }

        // Even an intervening snapshot must see the published prefix and preserve
        // the durable one. Publishing apply must not replace the file again.
        assert_eq!(sm.build_snapshot().await.unwrap().meta.last_log_id, old);
        let exported = sm.durable_image().unwrap();
        let recovered = reopen();
        assert_eq!(
            exported,
            serde_json::to_vec(&*recovered.inner.read()).unwrap()
        );
        assert_eq!(recovered.inner.read().last_applied_log, new);
        assert_eq!(recovered.inner.read().plan_tracker.applied_log_id, new);
        assert_eq!(sm.applied_state().await.unwrap().0, old);
        #[cfg(unix)]
        let image = std::fs::File::open(&path).unwrap();
        let segment = dir.path().join("raft-wal-00000000000000000001.log");
        let before = std::fs::read(&segment).unwrap();
        sm.apply(futures_util::stream::iter([Ok((blank, None))]))
            .await
            .unwrap();
        assert_eq!(sm.applied_state().await.unwrap().0, new);
        {
            let guard = sm.inner.read();
            assert_eq!(guard.plan_tracker.applied_log_id, new);
            assert_eq!(guard.plan_tracker.applied_log_id, guard.last_applied_log);
            assert_eq!(
                guard.plan_tracker.catalog_version,
                guard.catalog.catalog_version
            );
        }
        assert_eq!(sm.catalog_snapshot(), catalog);
        assert_eq!(std::fs::read(segment).unwrap(), before);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(
                image.metadata().unwrap().ino(),
                std::fs::metadata(&path).unwrap().ino()
            );
        }
    }

    #[tokio::test]
    async fn term_blank_cannot_skip_an_unapplied_catalog_change() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        let pending = CpEntry {
            log_id: log_id(1, 23),
            payload: EntryPayload::Normal(CpRequest::EnsureRouteKey {
                route_key: "pending".into(),
                shared_k: None,
            }),
        };
        let (mut store, blank) = append_term_blank(&path, Some(pending.clone())).await;
        let new = Some(blank.log_id);
        store.save_committed(new).await.unwrap();
        let mut before = RaftDisk::open_store(path.clone(), true, cluster_versions()).unwrap();
        assert_eq!(before.applied_state().await.unwrap().0, Some(log_id(1, 22)));
        assert!(!before
            .catalog_snapshot()
            .route_key_to_scope
            .contains_key("pending"));
        store
            .apply(futures_util::stream::iter([
                Ok((pending, None)),
                Ok((blank, None)),
            ]))
            .await
            .unwrap();
        let mut after = RaftDisk::open_store(path, true, cluster_versions()).unwrap();
        assert_eq!(after.applied_state().await.unwrap().0, new);
        assert!(after
            .catalog_snapshot()
            .route_key_to_scope
            .contains_key("pending"));
    }

    #[tokio::test]
    async fn term_blank_batched_with_a_later_change_persists_the_whole_batch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("raft-state.json");
        let (mut store, blank) = append_term_blank(&path, None).await;
        let previous = store.committed_mutation_count();
        store.save_committed(Some(blank.log_id)).await.unwrap();
        let change = CpEntry {
            log_id: CpLogId::new(blank.log_id.leader_id, blank.log_id.index + 1),
            payload: EntryPayload::Normal(CpRequest::EnsureRouteKey {
                route_key: "next".into(),
                shared_k: None,
            }),
        };
        let end = Some(change.log_id);
        store.blocking_append([change.clone()]).await.unwrap();
        store.save_committed(end).await.unwrap();
        let mut before = RaftDisk::open_store(path.clone(), true, cluster_versions()).unwrap();
        assert_eq!(before.applied_state().await.unwrap().0, Some(blank.log_id));
        assert_eq!(before.committed_mutation_count(), previous);
        store
            .apply(futures_util::stream::iter([
                Ok((blank, None)),
                Ok((change, None)),
            ]))
            .await
            .unwrap();
        let mut after = RaftDisk::open_store(path, true, cluster_versions()).unwrap();
        assert_eq!(after.applied_state().await.unwrap().0, end);
        assert_eq!(after.committed_mutation_count(), previous + 1);
        assert!(after
            .catalog_snapshot()
            .route_key_to_scope
            .contains_key("next"));
    }

    #[tokio::test]
    async fn term_blank_cannot_publish_after_a_disk_failure() {
        for committed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("raft-state.json");
            let (mut store, blank) = append_term_blank(&path, None).await;
            let new = Some(blank.log_id);
            if committed {
                store.save_committed(new).await.unwrap();
            }
            // Fail the commit itself or a writer between commit and apply.
            let restore = detach_wal(&path);
            if committed {
                assert!(store.save_vote(&CpVote::new(3, 2)).await.is_err());
                assert!(store
                    .apply(futures_util::stream::iter([Ok((blank, None))]))
                    .await
                    .is_err());
            } else {
                assert!(store.save_committed(new).await.is_err());
            }
            assert!(store.disk.as_ref().unwrap().is_failed());
            restore();
            let old = Some(log_id(1, 22));
            assert_eq!(store.applied_state().await.unwrap().0, old);
            let mut recovered = RaftDisk::open_store(path, true, cluster_versions()).unwrap();
            let durable = if committed { new } else { old };
            assert_eq!(recovered.read_committed().await.unwrap(), durable);
            assert_eq!(recovered.applied_state().await.unwrap().0, durable);
        }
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
        let store = RaftDisk::open_store(path.clone(), true, cluster_versions()).unwrap();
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
        let reopened = RaftDisk::open_store(path, true, cluster_versions()).unwrap();
        let state = reopened.inner.read();
        assert_eq!(
            state.current_snapshot.as_ref().map(|(m, _)| m.last_log_id),
            Some(Some(log_id(1, 22)))
        );
        assert_eq!(state.catalog, store.catalog_snapshot());
    }

    #[tokio::test]
    async fn rpc36_cancelled_undrain_waiting_for_member_gate_never_proposes() {
        let dir = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = ([127, 0, 0, 1], 1).into();
        let control = SocketControlPlane::open(
            PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1u64, addr)]))),
            Arc::new(SimClock::new(10 * SECOND)),
            dir.path().join("raft-state.json"),
            false,
            BTreeMap::new(),
            crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS,
            crate::control_plane::disk_watermarks::LocalDiskState::new(
                dir.path().to_path_buf(),
                Default::default(),
            ),
        )
        .unwrap();
        control.initialize_genesis_voter().await.unwrap();
        assert!(control.wait_leader_quorum_ready(1, Duration::from_secs(2)));
        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        control
            .voter
            .propose(CpRequest::BootstrapCluster {
                storage_nodes: vec![1, 2, 3, 4],
                shared_shuffle_k: DEFAULT_SHARED_SHUFFLE_K,
                initial_tablets: specs.iter().map(SerTabletSpec::from).collect(),
            })
            .unwrap();
        control
            .voter
            .propose(CpRequest::SetNodeDrain {
                node_id: 4,
                draining: true,
            })
            .unwrap();
        let term = control
            .voter
            .require_leader_with_quorum(control.voter.clock.now())
            .unwrap();
        let before = control.voter.ensure_applied_settled(term).unwrap();
        let undrain = NodeAdminRequest::SetDrain {
            node_id: 4,
            draining: false,
        };
        let cancel = peer_rpc::StreamCancel::new();
        let call = peer_rpc::AdminCall::new(2, Instant::now(), Arc::clone(&cancel));
        let result = std::thread::scope(|scope| {
            let gate = control.voter.member_ops_gate.lock();
            let queued =
                scope.spawn(|| control.leader_node_admin_for(undrain.clone(), Some(&call)));
            // The admission permit proves the request passed dispatch and cannot
            // yet have reached ReadIndex or a conditional proposal.
            while control.voter.backup_admission.inflight() == 0 {
                assert!(!queued.is_finished() && !call.expired());
                std::thread::yield_now();
            }
            cancel.trigger();
            drop(gate);
            queued.join().unwrap()
        });
        assert!(matches!(
            result,
            Err(ControlPlaneError::QuorumUnavailable(msg)) if msg == "peer RPC deadline exceeded"
        ));
        assert_eq!(control.voter.backup_admission.inflight(), 0);
        assert_eq!(control.voter.settled_applied_log_id(), Some(before));
        assert_eq!(control.status()["draining_nodes"], serde_json::json!([4]));

        let live = peer_rpc::AdminCall::new(2, Instant::now(), peer_rpc::StreamCancel::new());
        let receipt = control.leader_node_admin_for(undrain, Some(&live)).unwrap();
        assert_eq!(receipt["draining_nodes"], serde_json::json!([]));
        assert_eq!(control.status()["draining_nodes"], serde_json::json!([]));
        control.voter.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn m2_remove_node_resumes_tombstoned_learner_and_exposes_membership_status_fields() {
        let dir = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = ([127, 0, 0, 1], 1).into();
        let rpc = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1u64, addr)])));
        let clock = Arc::new(SimClock::new(10 * SECOND));
        let local_disk = crate::control_plane::disk_watermarks::LocalDiskState::new(
            dir.path().to_path_buf(),
            Default::default(),
        );
        let control = SocketControlPlane::open(
            rpc,
            clock,
            dir.path().join("raft-state.json"),
            false,
            BTreeMap::new(),
            crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS,
            local_disk,
        )
        .unwrap();
        control.initialize_genesis_voter().await.unwrap();
        for _ in 0..100 {
            if control.voter.is_raft_leader() && control.voter.settled_applied_log_id().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(control.voter.is_raft_leader());

        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        control
            .voter
            .propose(CpRequest::BootstrapCluster {
                storage_nodes: vec![1, 2, 3, 4],
                shared_shuffle_k: DEFAULT_SHARED_SHUFFLE_K,
                initial_tablets: specs.iter().map(SerTabletSpec::from).collect(),
            })
            .unwrap();
        // Enroll node 4 as a Raft learner, drain it, then commit ONLY the catalog tombstone
        // (simulating leader loss / disconnect between step 1 and step 2 of M2).
        control
            .voter
            .raft
            .add_learner(
                4,
                BasicNode {
                    addr: "127.0.0.1:4".into(),
                },
                false,
            )
            .await
            .unwrap();
        control
            .voter
            .propose(CpRequest::SetNodeDrain {
                node_id: 4,
                draining: true,
            })
            .unwrap();
        control
            .voter
            .propose(CpRequest::RemoveStorageNode { node_id: 4 })
            .unwrap();

        let status = control.status();
        assert_eq!(status["applied_voter_configs"], serde_json::json!([[1]]));
        assert!(status["membership_log_id"].is_object());
        assert_eq!(status["pending_removals"], serde_json::json!([4]));
        assert_eq!(status["pending_handoff"], serde_json::json!(false));

        // Retrying RemoveNode on a tombstoned learner must resume Raft learner cleanup instead of
        // failing with "unknown storage node 4".
        let first = control
            .leader_node_admin(NodeAdminRequest::RemoveNode { node_id: 4 })
            .expect("M2 retry must resume learner cleanup for tombstoned node 4");
        assert_eq!(first["removed"], serde_json::json!(true));
        assert_eq!(first["learners"], serde_json::json!([]));
        let ver_after_first = first["catalog_version"].as_u64().unwrap();

        // A second retry must be idempotent with zero new catalog version bumps.
        let second = control
            .leader_node_admin(NodeAdminRequest::RemoveNode { node_id: 4 })
            .expect("repeat RemoveNode on already-removed tombstone must be idempotent");
        assert_eq!(second["removed"], serde_json::json!(true));
        assert_eq!(second["catalog_version"].as_u64(), Some(ver_after_first));
        assert_eq!(control.status()["pending_removals"], serde_json::json!([]));
        control.voter.raft.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rpc36_rejects_legacy_ambiguous_relocate_voter_without_precondition() {
        let dir = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = ([127, 0, 0, 1], 1).into();
        let rpc = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1u64, addr)])));
        let clock = Arc::new(SimClock::new(10 * SECOND));
        let local_disk = crate::control_plane::disk_watermarks::LocalDiskState::new(
            dir.path().to_path_buf(),
            Default::default(),
        );
        let control = SocketControlPlane::open(
            rpc,
            clock,
            dir.path().join("raft-state.json"),
            false,
            BTreeMap::new(),
            crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS,
            local_disk,
        )
        .unwrap();
        control.initialize_genesis_voter().await.unwrap();
        // A settled local log does not guarantee that Raft metrics show a current-term
        // apply. Wait on the admin guard so the first request tests the legacy rejection.
        let check_ready = || {
            control
                .voter
                .require_leader_with_quorum(control.voter.clock.now())
        };
        let mut readiness = check_ready();
        for _ in 0..100 {
            if readiness.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            readiness = check_ready();
        }
        if let Err(err) = readiness {
            let metrics = control.voter.raft_metrics();
            panic!(
                "RPC 36 leader not ready: {err:?}, state={:?}, term={}, last_applied={:?}, settled={:?}",
                metrics.state,
                metrics.current_term,
                metrics.last_applied,
                control.voter.settled_applied_log_id(),
            );
        }
        let err = control
            .leader_node_admin(NodeAdminRequest::RelocateVoter {
                old_voter: 1,
                new_voter: 4,
            })
            .unwrap_err();
        assert!(
            matches!(err, ControlPlaneError::InvalidMutation(ref m) if m.contains("legacy relocate_voter")),
            "legacy RelocateVoter without precondition token must be rejected explicitly, got {err:?}"
        );

        // Capability probe is side-effect free and reports V2 support.
        let caps = control
            .leader_node_admin(NodeAdminRequest::ProbeCapabilities)
            .expect("ProbeCapabilities must succeed on upgraded leader");
        assert_eq!(caps["rpc"], serde_json::json!(36));
        assert_eq!(caps["relocate_voter_v2"], serde_json::json!(true));
        assert_eq!(caps["precondition_required"], serde_json::json!(true));
        assert_eq!(caps["handoff_status_separated"], serde_json::json!(true));

        // RelocateVoterV2 uses a distinct wire action tag rejected by legacy RPC 36 decoders.
        #[derive(Debug, Deserialize)]
        #[serde(tag = "action", rename_all = "snake_case")]
        #[allow(dead_code)]
        enum LegacyNodeAdmin {
            SetDrain { node_id: u64, draining: bool },
            RemoveNode { node_id: u64 },
            RelocateVoter { old_voter: u64, new_voter: u64 },
        }
        let v2_bytes = serde_json::to_vec(&NodeAdminRequest::RelocateVoterV2 {
            old_voter: 1,
            new_voter: 4,
            expected_membership_log_id: Some(log_id(1, 5)),
            expected_voters: BTreeSet::from([1, 2, 3]),
        })
        .unwrap();
        assert!(serde_json::from_slice::<LegacyNodeAdmin>(&v2_bytes).is_err());
        let probe_bytes = serde_json::to_vec(&NodeAdminRequest::ProbeCapabilities).unwrap();
        assert!(serde_json::from_slice::<LegacyNodeAdmin>(&probe_bytes).is_err());

        control.voter.raft.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wait_leader_quorum_ready_enforces_hard_deadline_for_self_and_remote_peer() {
        let dir = tempfile::tempdir().unwrap();
        let local = crate::control_plane::disk_watermarks::LocalDiskState::new(
            dir.path().to_path_buf(),
            Default::default(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let new_control = |rpc, name: &str| {
            SocketControlPlane::open(
                rpc,
                Arc::new(SimClock::new(10 * SECOND)),
                dir.path().join(name),
                false,
                BTreeMap::new(),
                crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS,
                local.clone(),
            )
            .unwrap()
        };

        // 1. Self target before initialization fails closed within budget.
        let self_cp = new_control(
            PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1u64, addr)]))),
            "self.json",
        );
        let start = Instant::now();
        assert!(!self_cp.wait_leader_quorum_ready(1, Duration::from_millis(100)));
        assert!(start.elapsed() < Duration::from_millis(350));

        // 2. Self target once initialized & leader succeeds without modifying applied log.
        self_cp.initialize_genesis_voter().await.unwrap();
        for _ in 0..100 {
            if self_cp.voter.is_raft_leader() && self_cp.voter.settled_applied_log_id().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let log_before = self_cp.voter.settled_applied_log_id().unwrap();
        assert!(self_cp.wait_leader_quorum_ready(1, Duration::from_secs(2)));
        assert_eq!(Some(log_before), self_cp.voter.settled_applied_log_id());
        self_cp.voter.raft.shutdown().await.unwrap();

        // 3. Remote peer delaying ProbeCapabilities by 2,700ms under a 2s budget must time out
        // strictly within the 2s budget and NEVER accept a late success at 2.7s.
        let rpc = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1u64, addr), (2, addr)])));
        let server = rpc.with_id(2);
        let remote = new_control(rpc, "remote.json");
        let task = tokio::spawn(server.serve(listener, |_from, method, body| async move {
            let req: NodeAdminRequest = serde_json::from_slice(&body).unwrap();
            assert_eq!(method, peer_rpc::NODE_ADMIN);
            assert!(matches!(req, NodeAdminRequest::ProbeCapabilities));
            tokio::time::sleep(Duration::from_millis(2700)).await;
            let reply: Result<serde_json::Value, ControlPlaneError> =
                Ok(serde_json::json!({"rpc": 36, "relocate_voter_v2": true}));
            peer_rpc::reply(Ok(reply)).map_err(|e| e.to_string())
        }));

        let start = Instant::now();
        let ready = tokio::task::spawn_blocking(move || {
            remote.wait_leader_quorum_ready(2, Duration::from_secs(2))
        })
        .await
        .unwrap();
        let elapsed = start.elapsed();
        task.abort();
        assert!(
            !ready && elapsed < Duration::from_millis(2250),
            "late remote ProbeCapabilities must time out within 2s budget: ready={ready} elapsed={elapsed:?}"
        );
    }

    #[tokio::test]
    async fn plan_id_and_completed_outcome_persist_across_raft_restart_and_status() {
        let dir = tempfile::tempdir().unwrap();
        let addr: std::net::SocketAddr = ([127, 0, 0, 1], 1).into();
        let open_control = |enrolled: bool| {
            let rpc = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1u64, addr)])));
            let clock = Arc::new(SimClock::new(10 * SECOND));
            let local_disk = crate::control_plane::disk_watermarks::LocalDiskState::new(
                dir.path().to_path_buf(),
                Default::default(),
            );
            SocketControlPlane::open(
                rpc,
                clock,
                dir.path().join("raft-state.json"),
                enrolled,
                BTreeMap::new(),
                crate::control_plane::repair::DEFAULT_DEAD_NODE_DELAY_NS,
                local_disk,
            )
            .unwrap()
        };

        let control = open_control(false);
        control.initialize_genesis_voter().await.unwrap();
        for _ in 0..100 {
            if control.voter.is_raft_leader() && control.voter.settled_applied_log_id().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(control.voter.is_raft_leader());

        let specs = crate::runtime::build_uniform_shared_specs(3, 4).unwrap();
        control
            .voter
            .propose(CpRequest::BootstrapCluster {
                storage_nodes: vec![1, 2, 3],
                shared_shuffle_k: DEFAULT_SHARED_SHUFFLE_K,
                initial_tablets: specs.iter().map(SerTabletSpec::from).collect(),
            })
            .unwrap();

        // Pick a tablet whose primary != 3 and secondary != 3 so we can move its secondary to 3.
        let (tid, target_sec, orig_sec) = {
            let cat = control.voter.store.catalog_snapshot();
            let t = cat.tablets.values().next().unwrap();
            let orig_sec = t.secondary.unwrap();
            let target = [1u64, 2, 3]
                .into_iter()
                .find(|&n| n != t.primary && n != orig_sec)
                .unwrap();
            (t.tablet_id, target, orig_sec)
        };

        // Plan 1: admit -> failover to target_sec -> cover -> finish.
        let v0 = control.voter.store.catalog_snapshot().catalog_version;
        let expected_p1_id = v0 + 1;
        let plan1 = StorageExpansion {
            node: target_sec,
            primaries: BTreeSet::new(),
            secondaries: BTreeSet::from([tid]),
        };
        assert_eq!(
            control
                .voter
                .propose(CpRequest::BeginRebalance {
                    version: v0,
                    plan: plan1,
                })
                .unwrap(),
            CpResponse::CatalogVersion(expected_p1_id)
        );
        let st1 = control.status();
        assert_eq!(st1["plan_metadata_present"], true);
        assert_eq!(st1["last_plan_id"], expected_p1_id);
        assert_eq!(st1["expansion"]["plan_id"], expected_p1_id);
        assert_eq!(st1["expansion"]["legacy_untracked"], false);
        assert_eq!(st1["expansion"]["admitted_catalog_version"], expected_p1_id);
        assert!(st1["expansion"]["admitted_log_id"].is_object());
        assert!(st1["last_completed_plan"].is_null());

        // Strict cf351b4f legacy reader compatibility while plan 1 is ACTIVE.
        fn legacy_first_cluster_version() -> u16 {
            1
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        enum LegacyCpBudgetKey {
            Scope(u32),
            Namespace(String),
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpShardId {
            scope_group: u32,
            tablet_id: u64,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpQuotaAmounts {
            active: u64,
            burst: u64,
            rate_per_hour: u64,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpQuotaPolicyEntry {
            key: LegacyCpBudgetKey,
            limits: LegacyCpQuotaAmounts,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpShardAllocation {
            key: LegacyCpBudgetKey,
            shard: LegacyCpShardId,
            issued: LegacyCpQuotaAmounts,
            generation: u64,
            #[serde(default)]
            initial_grant_boot_id: Option<String>,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        enum LegacyCpTransferParty {
            IdlePool,
            Shard(LegacyCpShardId),
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpPendingTransfer {
            tx_id: u64,
            policy_version: u64,
            key: LegacyCpBudgetKey,
            from: LegacyCpTransferParty,
            to: LegacyCpShardId,
            source_owner_epoch: u64,
            expected_source_generation: u64,
            amount: LegacyCpQuotaAmounts,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpQuotaLedger {
            policy_version: u64,
            quota_epoch: u64,
            #[serde(default)]
            policies: Vec<LegacyCpQuotaPolicyEntry>,
            #[serde(default)]
            allocations: Vec<LegacyCpShardAllocation>,
            #[serde(default)]
            pending_transfers: Vec<LegacyCpPendingTransfer>,
            #[serde(default)]
            min_effective_minute: Option<i64>,
            next_tx_id: u64,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpReplicatedCatalog {
            catalog_version: u64,
            #[serde(default = "legacy_first_cluster_version")]
            cluster_version: u16,
            next_scope_id: u32,
            default_shared_k: u16,
            storage_nodes: BTreeMap<u64, bool>,
            #[serde(default)]
            draining_nodes: BTreeSet<u64>,
            #[serde(default)]
            removed_nodes: BTreeSet<u64>,
            #[serde(default)]
            expansion: Option<StorageExpansion>,
            route_key_to_scope: BTreeMap<String, u32>,
            scope_to_route_key: BTreeMap<u32, String>,
            scope_placements: BTreeMap<u32, SerScopePlacement>,
            scope_quotas: BTreeMap<u32, SerQuotaLimits>,
            #[serde(default)]
            quota_ledger: Option<LegacyCpQuotaLedger>,
            tablets: Vec<CpTabletRecord>,
            migrations_completed: u64,
            failovers_completed: u64,
            committed_client_mutations: u64,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyRoutingState {
            catalog: LegacyCpReplicatedCatalog,
            #[serde(default)]
            reconfiguring: bool,
            healthy: BTreeMap<NodeId, bool>,
            watermarks: Vec<((ScopeGroupId, TabletId, NodeId), u64)>,
            leases: Vec<((TabletId, Epoch, NodeId), bool)>,
            #[serde(default)]
            valid_for_ns: u64,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyPersistedSnapshotImage {
            meta: CpSnapshotMeta,
            catalog: LegacyCpReplicatedCatalog,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        #[allow(dead_code)]
        struct LegacyCpStoreInner {
            vote: Option<CpVote>,
            committed: Option<CpLogId>,
            last_purged_log_id: Option<CpLogId>,
            log: BTreeMap<u64, CpEntry>,
            last_applied_log: Option<CpLogId>,
            last_membership: CpStoredMembership,
            catalog: LegacyCpReplicatedCatalog,
            #[serde(default, rename = "snapshot_idx")]
            _legacy_snapshot_idx: Option<u64>,
            current_snapshot: Option<(CpSnapshotMeta, Vec<u8>)>,
            snapshots_built: u64,
            snapshots_installed: u64,
        }

        let assert_legacy_readers_accept = |cp: &SocketControlPlane, phase: &str| {
            let (catalog_bytes, snap_bytes) = {
                let state = cp.voter.store.inner.read();
                let cat = serde_json::to_vec(&state.catalog).unwrap();
                let snap = serde_json::to_vec(&PersistedSnapshotImage {
                    meta: CpSnapshotMeta {
                        last_log_id: state.last_applied_log,
                        last_membership: state.last_membership.clone(),
                    },
                    catalog: state.catalog.clone(),
                })
                .unwrap();
                (cat, snap)
            };
            let decoded_cat: LegacyCpReplicatedCatalog = serde_json::from_slice(&catalog_bytes)
                .unwrap_or_else(|e| panic!("LegacyCpReplicatedCatalog failed at {phase}: {e}"));
            assert_eq!(decoded_cat.cluster_version, 1);

            // Strict baseline decoder negative checks: omitting `cluster_version` defaults to 1,
            // and malformed `"quota_ledger": 42` is strictly rejected.
            let mut cat_no_ver: serde_json::Value = serde_json::from_slice(&catalog_bytes).unwrap();
            cat_no_ver
                .as_object_mut()
                .unwrap()
                .remove("cluster_version");
            let decoded_no_ver: LegacyCpReplicatedCatalog =
                serde_json::from_value(cat_no_ver).unwrap();
            assert_eq!(decoded_no_ver.cluster_version, 1);

            let mut bad_quota: serde_json::Value = serde_json::from_slice(&catalog_bytes).unwrap();
            bad_quota
                .as_object_mut()
                .unwrap()
                .insert("quota_ledger".into(), serde_json::json!(42));
            assert!(
                serde_json::from_value::<LegacyCpReplicatedCatalog>(bad_quota).is_err(),
                "strict LegacyCpReplicatedCatalog must reject quota_ledger=42 at {phase}"
            );

            let _: LegacyPersistedSnapshotImage = serde_json::from_slice(&snap_bytes)
                .unwrap_or_else(|e| panic!("LegacyPersistedSnapshotImage failed at {phase}: {e}"));

            let routing = cp.routing_reply().unwrap();
            let routing_bytes = serde_json::to_vec(&routing).unwrap();
            let _: LegacyRoutingState = serde_json::from_slice(&routing_bytes)
                .unwrap_or_else(|e| panic!("LegacyRoutingState failed at {phase}: {e}"));

            let image_bytes = cp.durable_raft_image_for_backup().unwrap();
            let _: LegacyCpStoreInner = serde_json::from_slice(&image_bytes)
                .unwrap_or_else(|e| panic!("LegacyCpStoreInner failed at {phase}: {e}"));

            // Also verify atomic status_with_leader_routing binds exact real plan_tracker LogId
            // and preserves strict legacy RoutingState wire compatibility.
            let (raft_st, atomic_routing) = cp.status_with_leader_routing();
            let (atomic_rs, atomic_log_id) = atomic_routing.expect("leader must return routing");
            let _: LegacyRoutingState =
                serde_json::from_slice(&serde_json::to_vec(&atomic_rs).unwrap())
                    .unwrap_or_else(|e| panic!("atomic LegacyRoutingState failed at {phase}: {e}"));
            let plan_log_id: Option<CpLogId> =
                serde_json::from_value(raft_st["plan_applied_log_id"].clone()).unwrap();
            assert_eq!(atomic_log_id, plan_log_id);
            let active_legacy_untracked =
                crate::runtime::ClusterRuntime::active_expansion_is_legacy_untracked(
                    &raft_st["expansion"],
                );
            assert!(
                crate::runtime::ClusterRuntime::compute_plan_snapshot_consistent(
                    Some(cp.voter.voter_id.0),
                    atomic_rs.catalog.catalog_version,
                    atomic_log_id.as_ref(),
                    Some(cp.voter.voter_id.0),
                    raft_st["plan_metadata_present"].as_bool().unwrap_or(false),
                    raft_st["plan_catalog_version"].as_u64(),
                    plan_log_id.as_ref(),
                    active_legacy_untracked,
                ),
                "atomic leader status+routing must be strictly consistent at {phase}"
            );
            // Legacy reachability::data_status must ignore include_routing_snapshot requests.
            assert!(cp
                .data_status(1, br#"{"include_routing_snapshot":true}"#)
                .is_none());
        };

        assert_legacy_readers_accept(&control, "plan1_active");

        // Negative #1 on live SocketControlPlane: lagging `plan_tracker.applied_log_id` must
        // surface via `plan_applied_log_id` and cause `plan_snapshot_consistent` to return false.
        {
            let saved_tracker = {
                let mut state = control.voter.store.inner.write();
                let saved = state.plan_tracker.clone();
                let stale_idx = state
                    .last_applied_log
                    .expect("applied log exists")
                    .index
                    .saturating_sub(1);
                state.plan_tracker.applied_log_id = Some(log_id(1, stale_idx));
                saved
            };
            let (lag_raft, lag_routing) = control.status_with_leader_routing();
            let (lag_rs, lag_routing_log) = lag_routing.expect("leader routing present");
            let lag_plan_log: Option<CpLogId> =
                serde_json::from_value(lag_raft["plan_applied_log_id"].clone()).unwrap();
            assert_ne!(
                lag_routing_log, lag_plan_log,
                "status_from_state must expose real plan_tracker.applied_log_id rather than echoing raft.applied"
            );
            assert!(
                !crate::runtime::ClusterRuntime::compute_plan_snapshot_consistent(
                    Some(control.voter.voter_id.0),
                    lag_rs.catalog.catalog_version,
                    lag_routing_log.as_ref(),
                    Some(control.voter.voter_id.0),
                    lag_raft["plan_metadata_present"].as_bool().unwrap_or(false),
                    lag_raft["plan_catalog_version"].as_u64(),
                    lag_plan_log.as_ref(),
                    crate::runtime::ClusterRuntime::active_expansion_is_legacy_untracked(
                        &lag_raft["expansion"]
                    ),
                ),
                "lagging plan_tracker.applied_log_id must fail plan_snapshot_consistent"
            );

            // Negative #2 on live SocketControlPlane: active expansion with `legacy_untracked=true`
            // (checkpoint-recovered expansion lacking plan_id) must fail plan_snapshot_consistent.
            {
                let mut state = control.voter.store.inner.write();
                state.plan_tracker = saved_tracker.clone();
                state.plan_tracker.active_plan = None;
            }
            let (untracked_raft, untracked_routing) = control.status_with_leader_routing();
            let (untracked_rs, untracked_routing_log) =
                untracked_routing.expect("leader routing present");
            let untracked_plan_log: Option<CpLogId> =
                serde_json::from_value(untracked_raft["plan_applied_log_id"].clone()).unwrap();
            assert_eq!(untracked_raft["expansion"]["legacy_untracked"], true);
            assert!(untracked_raft["expansion"]["plan_id"].is_null());
            assert!(
                crate::runtime::ClusterRuntime::active_expansion_is_legacy_untracked(
                    &untracked_raft["expansion"]
                )
            );
            assert!(
                !crate::runtime::ClusterRuntime::compute_plan_snapshot_consistent(
                    Some(control.voter.voter_id.0),
                    untracked_rs.catalog.catalog_version,
                    untracked_routing_log.as_ref(),
                    Some(control.voter.voter_id.0),
                    untracked_raft["plan_metadata_present"]
                        .as_bool()
                        .unwrap_or(false),
                    untracked_raft["plan_catalog_version"].as_u64(),
                    untracked_plan_log.as_ref(),
                    crate::runtime::ClusterRuntime::active_expansion_is_legacy_untracked(
                        &untracked_raft["expansion"]
                    ),
                ),
                "active legacy_untracked expansion must fail plan_snapshot_consistent"
            );

            control.voter.store.inner.write().plan_tracker = saved_tracker;
        }

        // Move secondary onto target_sec with zero-copy settled state and finish plan 1.
        let (primary, epoch) = {
            let cat = control.voter.store.catalog_snapshot();
            let t = cat.tablets.get(&(0, tid)).unwrap();
            (t.primary, t.epoch)
        };
        control
            .voter
            .raft
            .client_write(CpRequest::FailoverTablet {
                scope_group: 0,
                tablet_id: tid,
                new_epoch: epoch + 1,
                new_primary: primary,
                new_secondary: Some(target_sec),
                backfill_cut_seq: 0,
                backfill_time_range: None,
                donor_node: None,
                retain_old_donor: None,
            })
            .await
            .unwrap();
        control
            .voter
            .propose(CpRequest::FinishExpansion { node: target_sec })
            .unwrap();

        let st_done1 = control.status();
        assert!(st_done1["expansion"].is_null());
        assert_eq!(st_done1["last_plan_id"], expected_p1_id);
        assert_eq!(st_done1["last_completed_plan"]["plan_id"], expected_p1_id);
        assert_eq!(st_done1["last_completed_plan"]["outcome"], "completed");
        assert_eq!(
            st_done1["last_completed_plan"]["completed_catalog_version"],
            st_done1["catalog_version"]
        );
        assert_legacy_readers_accept(&control, "plan1_completed");

        // Admit plan 2 (move secondary back to orig_sec), then shut down and restart from disk.
        let v2 = control.voter.store.catalog_snapshot().catalog_version;
        let expected_p2_id = v2 + 1;
        let plan2 = StorageExpansion {
            node: orig_sec,
            primaries: BTreeSet::new(),
            secondaries: BTreeSet::from([tid]),
        };
        control
            .voter
            .propose(CpRequest::BeginRebalance {
                version: v2,
                plan: plan2,
            })
            .unwrap();
        assert_legacy_readers_accept(&control, "plan2_active_before_restart");
        control.voter.raft.shutdown().await.unwrap();

        // Reopen from persisted WAL/snapshot and verify deterministic plan_id continuity.
        let reopened = open_control(true);
        for _ in 0..100 {
            if reopened.voter.is_raft_leader() && reopened.voter.settled_applied_log_id().is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(reopened.voter.is_raft_leader());

        let st_reopened = reopened.status();
        assert_eq!(st_reopened["last_plan_id"], expected_p2_id);
        assert_eq!(st_reopened["expansion"]["plan_id"], expected_p2_id);
        assert_eq!(
            st_reopened["expansion"]["admitted_catalog_version"],
            expected_p2_id
        );
        assert_eq!(
            st_reopened["last_completed_plan"]["plan_id"],
            expected_p1_id
        );
        assert_eq!(st_reopened["last_completed_plan"]["outcome"], "completed");
        assert_legacy_readers_accept(&reopened, "plan2_active_after_restart");

        // Complete plan 2 and admit plan 3 to prove strict monotonicity after restart.
        let epoch2 = reopened
            .voter
            .store
            .catalog_snapshot()
            .tablets
            .get(&(0, tid))
            .unwrap()
            .epoch;
        reopened
            .voter
            .raft
            .client_write(CpRequest::FailoverTablet {
                scope_group: 0,
                tablet_id: tid,
                new_epoch: epoch2 + 1,
                new_primary: primary,
                new_secondary: Some(orig_sec),
                backfill_cut_seq: 0,
                backfill_time_range: None,
                donor_node: None,
                retain_old_donor: None,
            })
            .await
            .unwrap();
        reopened
            .voter
            .propose(CpRequest::FinishExpansion { node: orig_sec })
            .unwrap();

        let v3 = reopened.voter.store.catalog_snapshot().catalog_version;
        let expected_p3_id = v3 + 1;
        reopened
            .voter
            .propose(CpRequest::BeginRebalance {
                version: v3,
                plan: StorageExpansion {
                    node: target_sec,
                    primaries: BTreeSet::new(),
                    secondaries: BTreeSet::from([tid]),
                },
            })
            .unwrap();
        let st3 = reopened.status();
        assert_eq!(st3["last_plan_id"], expected_p3_id);
        assert_eq!(st3["expansion"]["plan_id"], expected_p3_id);
        assert_eq!(st3["last_completed_plan"]["plan_id"], expected_p2_id);
        assert_eq!(st3["last_completed_plan"]["outcome"], "completed");
        assert_eq!(st3["plan_history"].as_array().unwrap().len(), 2);
        assert!(expected_p1_id < expected_p2_id && expected_p2_id < expected_p3_id);
        assert_legacy_readers_accept(&reopened, "plan3_active");

        reopened.voter.raft.shutdown().await.unwrap();
    }
}

#[cfg(test)]
mod admin_compat;
#[cfg(test)]
mod pre_vote_compat;
#[cfg(test)]
mod q9_routing_cache;

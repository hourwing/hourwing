// SPDX-License-Identifier: Apache-2.0
//! Bounded, multiplexed RPC between cluster processes over mutual TLS on a private listener.
//!
//! Every connection is TLS 1.3 with certificates from the cluster CA ([`crate::peer_tls`]). The
//! client checks that it reached `node-<target>`, and the server takes the sender from the client
//! certificate.
//!
//! A client keeps two long-lived connections to each peer: one for Raft and control-plane calls
//! and one for data-plane calls, so a saturated data plane never delays an election or a
//! heartbeat. A connection starts with the preface `HWPEER\r\n`, which never changes, and the
//! range of peer protocol versions the client speaks. The server answers with the newest version
//! both speak and its own range, or with version 0 and closes the connection when they share
//! none. The connection then carries any number of concurrent streams as frames (integers are
//! big-endian):
//!
//! ```text
//! HELLO   = "HWPEER\r\n" min:u16 max:u16                    client, once
//! ANSWER  = version:u16 min:u16 max:u16                     server, once
//! frame   = stream:u32 kind:u8 len:u32 payload[len]       len <= 64 KiB + 5
//! REQUEST = method:u8 body_len:u32 first body bytes         client
//! REPLY   = body_len:u32 first body bytes                   server
//! DATA    = further body bytes                              both
//! CANCEL, GRANT, PING, PONG = empty
//! ```
//!
//! Writers interleave bodies in 64 KiB chunks, so a large write never holds up a small call. A
//! primary write announces its length and sends its body only after the server reserved memory
//! for it (`GRANT`). A server answers work it cannot admit with an error on that stream and keeps
//! reading the connection. A client that gives up sends `CANCEL`, which aborts a primary write
//! and drops any other reply. A client pings every second and the server answers; when a peer
//! stops answering for eight seconds, every stream of the connection fails at once.

use crate::memory::{QueryMemory, QueryReservation, QUERY_BUSY};
use crate::peer_addr::{PeerAddr, PeerAddrAllowlist};
use crate::peer_tls::{self, PeerIdentity, PeerTls, RevocationWatch};
use crate::version::{peer_protocol, VersionRange};
use bytes::Bytes;
use parking_lot::{Condvar, Mutex, RwLock};
use rustls::pki_types::CertificateDer;
use serde::{de::DeserializeOwned, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore, TryAcquireError};

pub(crate) const VOTE: u8 = 1;
pub(crate) const APPEND: u8 = 2;
pub(crate) const SNAPSHOT: u8 = 3;
pub(crate) const ROUTING: u8 = 4;
pub(crate) const ENSURE_ROUTE: u8 = 5;
pub(crate) const HEARTBEAT: u8 = 6;
pub(crate) const PRIMARY_WRITE: u8 = 7;
pub(crate) const REPLICATE: u8 = 8;
pub(crate) const READ: u8 = 9;
pub(crate) const VERIFY: u8 = 10;
pub(crate) const STATUS: u8 = 11;
pub(crate) const READ_PARTIAL_RATE: u8 = 12;
pub(crate) const VERIFY_BATCH: u8 = 13;
// 14 and 15 carried the removed whole-tablet rebuild and stay unassigned.
pub(crate) const TRANSFER_LEADER: u8 = 16;
/// A new secondary asks its primary for the enrollment cut, allocator and retry ledger.
pub(crate) const ENROLL: u8 = 17;
/// A secondary copies one bounded logical slice of history it lacks.
pub(crate) const BACKFILL: u8 = 18;
/// A storage node tells the control-plane leader that it is leaving or back.
pub(crate) const DEPART: u8 = 19;
/// A replica reports its coverage milestone to the control-plane leader.
pub(crate) const COVERAGE: u8 = 20;
/// A storage node tells a voter that it is alive, so a voter that becomes leader continues the
/// failure detector instead of restarting it.
pub(crate) const PRESENCE: u8 = 21;
pub(crate) const EXPANSION_PROBE: u8 = 22;

pub(crate) const METADATA_WRITE: u8 = 28;
pub(crate) const METADATA_READ: u8 = 29;
// 30 carried the removed best-effort EXEMPLAR_WRITE RPC and stays unassigned.
/// A coordinator asks a tablet's serving primary for committed disk-backed exemplars.
pub(crate) const EXEMPLAR_READ: u8 = 31;
/// Optional storage-only membership check for a paused backfilling peer.
pub(crate) const KNOWN_SERIES: u8 = 32;
/// Query-only extension. Up to four co-located tablets share a window plan.
pub(crate) const READ_WINDOW_NODE: u8 = 33;
/// Read-only churn governance & cardinality snapshot (W8).
pub(crate) const CARDINALITY_STATUS: u8 = 34;
/// Raft Pre-Vote probe (W6; older peers return `unknown peer RPC method` and fall back cleanly).
pub(crate) const PRE_VOTE: u8 = 35;
/// Authenticated cluster node administration (drain / undrain / membership ops, Stage 2 S5-1/S5-2).
pub(crate) const NODE_ADMIN: u8 = 36;
/// Authenticated two-phase online consistent backup cut coordination (Stage 2 S5-3 / V2).
pub(crate) const BACKUP_SNAPSHOT: u8 = 37;
/// Maximum request body size for `BACKUP_SNAPSHOT` RPC frames (`64 KiB`).
pub(crate) const BACKUP_SNAPSHOT_MAX_REQUEST_BYTES: usize = 64 << 10;
/// Storage-node-only A1 internal dynamic quota scheduling & two-phase transfer coordination (W8 Step 11).
pub(crate) const QUOTA_SCHEDULE: u8 = 38;
/// Query-only node-level batch read extension (Q5 Phase 2; older peers return
/// `unknown peer RPC method` and coordinators fall back cleanly to pipelined `READ`).
pub(crate) const READ_BATCH: u8 = 39;

/// Sender ID of stateless gateways (`--role=gateway`). Gateways prove the shared gateway
/// certificate and may call only client-coordinator and status RPCs (never Raft or replication).
pub(crate) const GATEWAY_SENDER_ID: u64 = 0;

/// The first bytes of every connection. They never change: versions are negotiated after them.
const PREFACE: &[u8; 8] = b"HWPEER\r\n";
const HELLO_LEN: usize = PREFACE.len() + 4;
const ANSWER_LEN: usize = 6;
const FRAME_HEADER_LEN: usize = 4 + 1 + 4;
const REQUEST_PREFIX_LEN: usize = 1 + 4;
const REPLY_PREFIX_LEN: usize = 4;
/// Body bytes per frame: the unit in which writers interleave streams.
const CHUNK: usize = 64 << 10;
const MAX_FRAME: usize = CHUNK + REQUEST_PREFIX_LEN;
/// Bytes a writer gathers before one write, so small frames share TLS records.
const BATCH: usize = 256 << 10;

const KIND_REQUEST: u8 = 1;
const KIND_REPLY: u8 = 2;
const KIND_DATA: u8 = 3;
const KIND_CANCEL: u8 = 4;
const KIND_GRANT: u8 = 5;
const KIND_PING: u8 = 6;
const KIND_PONG: u8 = 7;

const MAX_BODY: usize = 96 << 20;
const MAX_RAFT_BODY: usize = 8 << 20;
const MAX_RATE_RPC_BODY: usize = 8 << 20;
const TIMEOUT: Duration = Duration::from_secs(4);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const DATA_TIMEOUT: Duration = Duration::from_secs(10);
const CANCEL_POLL_STEP: Duration = Duration::from_millis(25);
// Optional membership checks only help during the primary's short preflight.
const KNOWN_SERIES_TIMEOUT: Duration = Duration::from_millis(250);
const KNOWN_SERIES_SLOTS: usize = 2;
/// Dedicated inbound admission slots & byte budget for read-only governance RPC 34
/// so heavy cardinality snapshots never compete with control/heartbeat permits or bytes.
const GOVERNANCE_SLOTS: usize = 4;
const GOVERNANCE_BYTES: usize = 2 << 20;
const KEEPALIVE: Keepalive = Keepalive {
    interval: Duration::from_secs(1),
    timeout: Duration::from_secs(8),
};
pub(crate) const PRIMARY_REPLY_WAIT: Duration = Duration::from_secs(12);
const PRIMARY_SERVER_TIMEOUT: Duration = Duration::from_secs(17);
const PRIMARY_CLIENT_TIMEOUT: Duration = Duration::from_secs(18);
const HANDSHAKES: usize = 128;
const MAX_OPEN_SOCKETS: usize = 512;
const IO_THREADS: usize = 2;
const BUSY: &str = "peer busy: lane is full";

/// Admission limits of one server, shared by all its connections.
#[derive(Clone, Copy)]
struct Limits {
    control: usize,
    data: usize,
    primary_streams: usize,
    primary_bytes: usize,
    decoders: usize,
    replicas: usize,
    reads: usize,
    read_waiters: usize,
    /// Buffered request bodies per lane; primary writes and replication have their own budgets.
    raft_bytes: usize,
    control_bytes: usize,
    replica_bytes: usize,
    data_bytes: usize,
    streams_per_connection: usize,
    /// Per-connection cap on queued outbound reply bytes.
    conn_outbound_bytes: usize,
    /// Server-wide cap on queued outbound reply bytes across all connections.
    server_outbound_bytes: usize,
    /// Per-connection cap on queued outbound reply messages.
    conn_outbound_messages: usize,
    /// Maximum time a server connection writer may stall without write progress.
    write_timeout: Duration,
    /// A connection closes when a whole frame, even a ping, takes longer than this.
    idle: Duration,
}

const LIMITS: Limits = Limits {
    control: 64,
    data: 64,
    primary_streams: 64,
    primary_bytes: 192 << 20,
    decoders: 4,
    replicas: 16,
    reads: 16,
    read_waiters: 16,
    raft_bytes: 256 << 20,
    control_bytes: 64 << 20,
    replica_bytes: 128 << 20,
    data_bytes: 512 << 20,
    streams_per_connection: 256,
    conn_outbound_bytes: 32 << 20,
    server_outbound_bytes: 128 << 20,
    conn_outbound_messages: 512,
    write_timeout: DATA_TIMEOUT,
    idle: Duration::from_secs(30),
};

#[derive(Clone, Copy)]
struct Keepalive {
    interval: Duration,
    timeout: Duration,
}

/// Cooperative cancellation token attached to cancellable RPC streams on
/// the storage server. Triggered when `KIND_CANCEL` arrives, the connection
/// closes, or the stream finishes/times out.
pub(crate) struct StreamCancel {
    flag: AtomicBool,
    notify: tokio::sync::Notify,
}

impl StreamCancel {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            flag: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        })
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    pub(crate) fn flag(&self) -> &AtomicBool {
        &self.flag
    }

    pub(crate) fn trigger(&self) {
        if !self.flag.swap(true, Ordering::Release) {
            self.notify.notify_waiters();
        }
    }

    /// Resolves when this stream is cancelled, registering the waiter before
    /// reading `flag` so a concurrent `trigger()` cannot lose a wakeup.
    pub(crate) async fn cancelled(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.flag.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }
}

/// The control worker may still be queued when the stream times out or is cancelled.
#[derive(Clone)]
pub(crate) struct AdminCall {
    pub(crate) deadline: Instant,
    pub(crate) sender: u64,
    cancel: Arc<StreamCancel>,
}

impl AdminCall {
    pub(crate) fn new(sender: u64, accepted: Instant, cancel: Arc<StreamCancel>) -> Self {
        Self {
            deadline: accepted + TIMEOUT,
            sender,
            cancel,
        }
    }

    pub(crate) fn expired(&self) -> bool {
        self.cancel.is_cancelled() || Instant::now() >= self.deadline
    }
}

pub(crate) struct PeerBody {
    bytes: Vec<u8>,
    /// Memory and decoder or control reservations that end with the body.
    _held: [Option<OwnedSemaphorePermit>; 2],
    cancel: Option<Arc<StreamCancel>>,
    pub(crate) admin: Option<Box<AdminCall>>,
}

impl PeerBody {
    pub(crate) fn cancel(&self) -> Option<Arc<StreamCancel>> {
        self.cancel.clone()
    }
}

impl std::ops::Deref for PeerBody {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

fn is_cancellable_read_method(method: u8) -> bool {
    matches!(
        method,
        READ | READ_BATCH | READ_PARTIAL_RATE | READ_WINDOW_NODE | VERIFY_BATCH
    )
}

/// The body of one request, encoded and checked against the limit of its method.
pub(crate) struct Frame {
    method: u8,
    body: Vec<u8>,
}

impl Frame {
    fn new(method: u8, body: Vec<u8>) -> io::Result<Self> {
        if body.len() > body_limit(method) {
            return Err(too_large());
        }
        if body.is_empty() {
            return Err(invalid("empty peer request"));
        }
        Ok(Self { method, body })
    }
}

fn is_known_method(method: u8) -> bool {
    matches!(
        method,
        VOTE..=VERIFY_BATCH
            | TRANSFER_LEADER..=EXPANSION_PROBE
            | METADATA_WRITE
            | METADATA_READ
            | EXEMPLAR_READ
            | KNOWN_SERIES
            | READ_WINDOW_NODE
            | CARDINALITY_STATUS
            | PRE_VOTE
            | NODE_ADMIN
            | BACKUP_SNAPSHOT
            | QUOTA_SCHEDULE
            | READ_BATCH
    )
}

pub(crate) fn is_raft_method(method: u8) -> bool {
    matches!(
        method,
        VOTE | APPEND | SNAPSHOT | TRANSFER_LEADER | PRE_VOTE
    )
}

fn is_control_method(method: u8) -> bool {
    matches!(
        method,
        VOTE | APPEND
            | SNAPSHOT
            | TRANSFER_LEADER
            | PRE_VOTE
            | ROUTING
            | ENSURE_ROUTE
            | HEARTBEAT
            | STATUS
            | CARDINALITY_STATUS
            | ENROLL
            | DEPART
            | COVERAGE
            | PRESENCE
            | EXPANSION_PROBE
            | NODE_ADMIN
            | BACKUP_SNAPSHOT
            | QUOTA_SCHEDULE
    )
}

pub(crate) fn is_gateway_method(method: u8) -> bool {
    matches!(
        method,
        ROUTING
            | ENSURE_ROUTE
            | PRIMARY_WRITE
            | READ
            | READ_BATCH
            | READ_PARTIAL_RATE
            | READ_WINDOW_NODE
            | VERIFY
            | VERIFY_BATCH
            | METADATA_READ
            | METADATA_WRITE
            | EXEMPLAR_READ
            | STATUS
            | CARDINALITY_STATUS
            | NODE_ADMIN
            | BACKUP_SNAPSHOT
    )
}

/// Idempotent methods a client resends once when their connection is lost.
fn is_retryable(method: u8) -> bool {
    matches!(
        method,
        ROUTING
            | HEARTBEAT
            | READ
            | READ_BATCH
            | READ_PARTIAL_RATE
            | READ_WINDOW_NODE
            | VERIFY
            | VERIFY_BATCH
            | STATUS
            | CARDINALITY_STATUS
            | EXEMPLAR_READ
    )
}

/// Methods whose body waits for the server to reserve memory.
fn needs_grant(method: u8) -> bool {
    method == PRIMARY_WRITE
}

fn client_timeout(method: u8) -> Duration {
    if method == PRIMARY_WRITE {
        PRIMARY_CLIENT_TIMEOUT
    } else if method == BACKUP_SNAPSHOT {
        Duration::from_secs(30)
    } else if method == NODE_ADMIN {
        Duration::from_secs(12)
    } else if is_control_method(method) {
        TIMEOUT
    } else {
        DATA_TIMEOUT
    }
}

fn is_connection_closed_err(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::UnexpectedEof
    )
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Lane {
    Control,
    Data,
}

fn lane(method: u8) -> Lane {
    if is_control_method(method) {
        Lane::Control
    } else {
        Lane::Data
    }
}

#[derive(Clone)]
pub(crate) struct PeerRpc {
    pub id: u64,
    /// Immutable genesis set, also the quorum for the separate metadata log.
    pub peers: Arc<BTreeMap<u64, PeerAddr>>,
    directory: PeerDirectory,
    allowlist: Arc<PeerAddrAllowlist>,
    moving: Arc<Mutex<Option<Instant>>>,
    reconfiguring: Arc<Mutex<Option<Instant>>>,
    tls: Arc<PeerTls>,
    mux: Arc<Mux>,
    pub(crate) failures: Arc<crate::control_plane::reachability::Failures>,
}

/// The client connections of one process and the small runtime that drives them.
struct Mux {
    state: Mutex<MuxState>,
    keepalive: Keepalive,
    instance: u128,
    opened: AtomicU64,
    // Completed coordinator reads only. Includes both bodies, not framing,
    // TLS, abandoned attempts or replication. Shared by clones of this mux.
    read_bytes: [AtomicU64; 3],
    read_cancelled_before_dispatch: Arc<AtomicU64>,
}

/// Maximum concurrent pipelined read streams per client->peer `Link`.
/// Kept strictly below `Server::reads` (`read_slots + 16 >= 17`, `24` on 4 GiB nodes)
/// so concurrent queries sharing a client connection never trigger self-inflicted `BUSY`.
pub(crate) const MAX_PIPELINED_READS_PER_LINK: usize = 16;

#[derive(Default)]
struct ReadTokenState {
    in_flight: usize,
    active_queries: usize,
    waiters: usize,
}

/// Shared per-target concurrency token pool for pipelined `READ` streams.
struct ReadTokenPool {
    limit: usize,
    state: Mutex<ReadTokenState>,
    available: Condvar,
}

struct ActiveQueryGuard {
    pool: Arc<ReadTokenPool>,
}

impl Drop for ActiveQueryGuard {
    fn drop(&mut self) {
        let mut st = self.pool.state.lock();
        st.active_queries = st.active_queries.saturating_sub(1);
        self.pool.available.notify_all();
    }
}

struct ReadTokenGuard {
    pool: Arc<ReadTokenPool>,
}

impl Drop for ReadTokenGuard {
    fn drop(&mut self) {
        let mut st = self.pool.state.lock();
        st.in_flight = st.in_flight.saturating_sub(1);
        self.pool.available.notify_all();
    }
}

impl ReadTokenPool {
    fn new(limit: usize) -> Self {
        Self {
            limit: limit.max(1),
            state: Mutex::new(ReadTokenState::default()),
            available: Condvar::new(),
        }
    }

    fn enter_query(self: &Arc<Self>) -> ActiveQueryGuard {
        let mut st = self.state.lock();
        st.active_queries += 1;
        ActiveQueryGuard {
            pool: Arc::clone(self),
        }
    }

    /// Acquire one token when the caller currently holds zero tokens (deadlock-free).
    fn acquire_one(
        self: &Arc<Self>,
        deadline: Instant,
        cancel: Option<&AtomicBool>,
    ) -> io::Result<ReadTokenGuard> {
        struct WaiterCount<'a> {
            pool: &'a ReadTokenPool,
        }
        impl Drop for WaiterCount<'_> {
            fn drop(&mut self) {
                let mut st = self.pool.state.lock();
                st.waiters = st.waiters.saturating_sub(1);
            }
        }

        let mut st = self.state.lock();
        if st.in_flight < self.limit {
            st.in_flight += 1;
            return Ok(ReadTokenGuard {
                pool: Arc::clone(self),
            });
        }
        st.waiters += 1;
        drop(st);
        let _waiter_guard = WaiterCount { pool: self };

        let mut st = self.state.lock();
        loop {
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                return Err(rpc_cancelled());
            }
            if st.in_flight < self.limit {
                st.in_flight += 1;
                return Ok(ReadTokenGuard {
                    pool: Arc::clone(self),
                });
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(timed_out());
            }
            let step = if cancel.is_some() {
                rem.min(CANCEL_POLL_STEP)
            } else {
                rem
            };
            self.available.wait_for(&mut st, step);
        }
    }

    /// Non-blocking attempt to acquire an additional token while already holding
    /// `my_in_flight >= 1` tokens. Never blocks so in-flight replies always drain.
    fn try_acquire_more(self: &Arc<Self>, my_in_flight: usize) -> Option<ReadTokenGuard> {
        let mut st = self.state.lock();
        if st.in_flight >= self.limit || st.waiters > 0 {
            return None;
        }
        if st.active_queries > 1 {
            let fair_cap = (self.limit / st.active_queries).max(1);
            if my_in_flight >= fair_cap {
                return None;
            }
        }
        st.in_flight += 1;
        Some(ReadTokenGuard {
            pool: Arc::clone(self),
        })
    }

    #[cfg(test)]
    fn stats(&self) -> (usize, usize, usize) {
        let st = self.state.lock();
        (st.in_flight, st.active_queries, st.waiters)
    }
}

#[derive(Default)]
struct MuxState {
    runtime: Option<tokio::runtime::Runtime>,
    links: HashMap<(u64, Lane), Arc<Link>>,
    read_tokens: HashMap<u64, Arc<ReadTokenPool>>,
}

impl Mux {
    fn new(keepalive: Keepalive) -> Self {
        Self {
            state: Mutex::new(MuxState::default()),
            keepalive,
            instance: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
            opened: AtomicU64::new(0),
            read_bytes: Default::default(),
            read_cancelled_before_dispatch: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl Drop for Mux {
    fn drop(&mut self) {
        if let Some(runtime) = self.state.get_mut().runtime.take() {
            runtime.shutdown_background();
        }
    }
}

type PeerDirectory = Arc<RwLock<BTreeMap<u64, PeerAddr>>>;

impl PeerRpc {
    pub(crate) fn tls_fingerprints(&self) -> (&str, &str) {
        (self.tls.ca_sha256(), self.tls.leaf_spki_sha256())
    }

    pub(crate) fn addresses(&self) -> BTreeMap<u64, PeerAddr> {
        self.directory.read().clone()
    }

    pub(crate) fn extend_directory(&self, additions: &BTreeMap<u64, PeerAddr>) {
        let mut directory = self.directory.write();
        if self.peers.len() + additions.len() > directory.len() {
            directory.extend(additions.clone());
            self.note_expansion();
        }
    }

    pub(crate) fn has_joins(&self) -> bool {
        self.directory.read().len() > self.peers.len()
    }

    pub(crate) fn note_expansion(&self) {
        *self.moving.lock() = Some(Instant::now());
    }

    /// A short retry hint for planned departures and replica reconfiguration.
    /// Keep it separate from expansion so ordinary recovery never defers checkpoints.
    pub(crate) fn note_reconfiguration(&self) {
        *self.reconfiguring.lock() = Some(Instant::now());
    }

    pub(crate) fn recent_reconfiguration(&self) -> bool {
        self.reconfiguring
            .lock()
            .is_some_and(|started| started.elapsed() < Duration::from_secs(3))
    }

    #[cfg(test)]
    pub(crate) fn clear_expansion_hint(&self) {
        *self.moving.lock() = None;
    }

    pub(crate) fn moving_tablets(&self) -> bool {
        self.moving
            .lock()
            .is_some_and(|at| at.elapsed() < Duration::from_secs(3))
    }

    pub(crate) fn allowlist(&self) -> &Arc<PeerAddrAllowlist> {
        &self.allowlist
    }

    #[cfg(test)]
    pub(crate) fn new(id: u64, peers: Arc<BTreeMap<u64, PeerAddr>>, tls: Arc<PeerTls>) -> Self {
        Self::new_with_allowlist(id, peers, tls, Arc::new(PeerAddrAllowlist::default()))
    }

    pub(crate) fn new_with_allowlist(
        id: u64,
        peers: Arc<BTreeMap<u64, PeerAddr>>,
        tls: Arc<PeerTls>,
        allowlist: Arc<PeerAddrAllowlist>,
    ) -> Self {
        Self {
            id,
            directory: Arc::new(RwLock::new((*peers).clone())),
            allowlist,
            moving: Arc::default(),
            reconfiguring: Arc::default(),
            peers,
            tls,
            mux: Arc::new(Mux::new(KEEPALIVE)),
            failures: Default::default(),
        }
    }

    /// A client or server with the shared test certificate of its identity.
    #[cfg(test)]
    pub(crate) fn for_test<A: Clone + Into<PeerAddr>>(
        id: u64,
        peers: Arc<BTreeMap<u64, A>>,
    ) -> Self {
        let identity = if id == GATEWAY_SENDER_ID {
            PeerIdentity::Gateway
        } else {
            PeerIdentity::Node(id)
        };
        let peers = peers
            .iter()
            .map(|(&id, addr)| (id, addr.clone().into()))
            .collect();
        Self::new(id, Arc::new(peers), peer_tls::test_tls(identity))
    }

    #[cfg(test)]
    pub(crate) fn with_id(&self, id: u64) -> Self {
        Self::for_test(id, Arc::clone(&self.peers))
    }

    pub(crate) fn max_body_len(method: u8) -> usize {
        body_limit(method)
    }

    fn addr(&self, target: u64) -> io::Result<PeerAddr> {
        self.directory
            .read()
            .get(&target)
            .cloned()
            .ok_or_else(|| invalid("unknown peer"))
    }

    pub(crate) fn encode_json<Q: Serialize + ?Sized>(
        &self,
        method: u8,
        request: &Q,
    ) -> io::Result<Frame> {
        let mut body = Vec::with_capacity(64);
        let mut sink = BoundedFrame {
            frame: &mut body,
            limit: body_limit(method),
            oversized: false,
        };
        if let Err(error) = serde_json::to_writer(&mut sink, request) {
            if sink.oversized {
                return Err(too_large());
            }
            return Err(error.into());
        }
        Frame::new(method, body)
    }

    pub(crate) fn encode_raw_with<F>(
        &self,
        method: u8,
        estimated_payload_len: usize,
        write_payload: F,
    ) -> io::Result<Frame>
    where
        F: FnOnce(&mut Vec<u8>, usize) -> io::Result<()>,
    {
        let limit = body_limit(method);
        let mut body = Vec::with_capacity(estimated_payload_len.min(limit));
        write_payload(&mut body, limit)?;
        Frame::new(method, body)
    }

    #[cfg(test)]
    pub(crate) fn encode_raw(&self, method: u8, payload: &[u8]) -> io::Result<Frame> {
        self.encode_raw_with(method, payload.len(), |body, limit| {
            if payload.len() > limit {
                return Err(too_large());
            }
            body.extend_from_slice(payload);
            Ok(())
        })
    }

    pub fn call<Q: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
    ) -> io::Result<R> {
        let frame = self.encode_json(method, request)?;
        self.call_frame(target, frame)
    }

    pub(crate) fn call_with_cancel<Q: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        cancel: Option<&AtomicBool>,
    ) -> io::Result<R> {
        let frame = self.encode_json(method, request)?;
        let timeout = client_timeout(frame.method);
        let (body, _) = self.exchange(target, frame, timeout, None, cancel)?;
        decode_reply(&body)
    }

    pub(crate) fn call_reply_bytes<Q: Serialize + ?Sized>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
    ) -> io::Result<Vec<u8>> {
        let frame = self.encode_json(method, request)?;
        self.call_frame_bytes(target, frame)
    }

    /// Reserve the announced reply size before the mux allocates its buffer.
    pub(crate) fn call_query<Q: Serialize + ?Sized>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        memory: &Arc<QueryMemory>,
    ) -> io::Result<Bytes> {
        self.call_query_with_cancel(target, method, request, memory, None)
    }

    pub(crate) fn call_query_with_cancel<Q: Serialize + ?Sized>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        memory: &Arc<QueryMemory>,
        cancel: Option<&AtomicBool>,
    ) -> io::Result<Bytes> {
        let frame = self.encode_json(method, request)?;
        let (body, reservation) =
            self.exchange(target, frame, client_timeout(method), Some(memory), cancel)?;
        Ok(reservation
            .ok_or_else(|| invalid("missing query reservation"))?
            .bind(body)?)
    }

    /// Pipelined variant of [`Self::call_query_with_cancel`] multiplexing multiple
    /// query requests to `target` over its single `Link` under the shared per-target
    /// token pool (`MAX_PIPELINED_READS_PER_LINK = 16`), without spawning OS threads.
    ///
    /// Returns `(sent_instant, reply_bytes)` in exact input index order, or `(idx, err)`
    /// naming the request that failed.
    pub(crate) fn call_queries_pipelined<Q: Serialize>(
        &self,
        target: u64,
        method: u8,
        requests: &[Q],
        memory: &Arc<QueryMemory>,
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<(Instant, Bytes)>, (usize, io::Error)> {
        self.call_queries_pipelined_with_timeout(
            target,
            method,
            requests,
            client_timeout(method),
            memory,
            cancel,
        )
    }

    pub(crate) fn call_queries_pipelined_with_timeout<Q: Serialize>(
        &self,
        target: u64,
        method: u8,
        requests: &[Q],
        timeout: Duration,
        memory: &Arc<QueryMemory>,
        cancel: Option<&AtomicBool>,
    ) -> Result<Vec<(Instant, Bytes)>, (usize, io::Error)> {
        let total = requests.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut bodies = Vec::with_capacity(total);
        for (idx, req) in requests.iter().enumerate() {
            let frame = self.encode_json(method, req).map_err(|e| (idx, e))?;
            bodies.push(Bytes::from(frame.body));
        }

        let deadline = Instant::now() + timeout;
        let retryable = is_retryable(method);
        let tokens = self.read_tokens(target);
        let _active_query = tokens.enter_query();

        let (tx, rx) = std::sync::mpsc::channel::<(usize, io::Result<Received>)>();
        let mut pending: VecDeque<usize> = (0..total).collect();
        let mut retried = vec![false; total];
        let mut sent_at: Vec<Option<Instant>> = vec![None; total];
        let mut results: Vec<Option<(Instant, Bytes)>> = vec![None; total];
        let mut in_flight: Vec<Option<(Started, ReadTokenGuard)>> =
            (0..total).map(|_| None).collect();
        let mut in_flight_count = 0usize;
        let mut completed = 0usize;

        let counter_idx = match method {
            READ | READ_BATCH => Some(0),
            READ_PARTIAL_RATE | READ_WINDOW_NODE => Some(1),
            VERIFY | VERIFY_BATCH => Some(2),
            _ => None,
        };

        while completed < total {
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                let first = pending
                    .front()
                    .copied()
                    .or_else(|| in_flight.iter().position(Option::is_some))
                    .unwrap_or(0);
                return Err((first, rpc_cancelled()));
            }
            while let Some(&next_idx) = pending.front() {
                let token = if in_flight_count == 0 {
                    tokens
                        .acquire_one(deadline, cancel)
                        .map_err(|err| (next_idx, err))?
                } else {
                    match tokens.try_acquire_more(in_flight_count) {
                        Some(tok) => tok,
                        None => break,
                    }
                };
                pending.pop_front();
                let sent = Instant::now();
                let started = match self.start(
                    target,
                    method,
                    &bodies[next_idx],
                    Waiter::IndexedSync(next_idx, tx.clone(), Some(Arc::clone(memory))),
                ) {
                    Ok(started) => started,
                    Err(err) => {
                        drop(token);
                        return Err((next_idx, err));
                    }
                };
                sent_at[next_idx] = Some(sent);
                in_flight[next_idx] = Some((started, token));
                in_flight_count += 1;
            }

            let (idx, result) = if let Some(flag) = cancel {
                loop {
                    if flag.load(Ordering::Relaxed) {
                        let first = in_flight.iter().position(Option::is_some).unwrap_or(0);
                        return Err((first, rpc_cancelled()));
                    }
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        let first = in_flight.iter().position(Option::is_some).unwrap_or(0);
                        return Err((first, timed_out()));
                    }
                    match rx.recv_timeout(rem.min(CANCEL_POLL_STEP)) {
                        Ok(item) => break item,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                            let first = in_flight.iter().position(Option::is_some).unwrap_or(0);
                            return Err((first, lost()));
                        }
                    }
                }
            } else {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    let first = in_flight.iter().position(Option::is_some).unwrap_or(0);
                    return Err((first, timed_out()));
                }
                match rx.recv_timeout(rem) {
                    Ok(item) => item,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        let first = in_flight.iter().position(Option::is_some).unwrap_or(0);
                        return Err((first, timed_out()));
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        let first = in_flight.iter().position(Option::is_some).unwrap_or(0);
                        return Err((first, lost()));
                    }
                }
            };

            if let Some((mut started, token)) = in_flight[idx].take() {
                started.armed = false;
                drop(started);
                drop(token);
                in_flight_count -= 1;
            }
            match result {
                Ok((reply_body, reservation)) => {
                    if let Some(c_idx) = counter_idx {
                        self.mux.read_bytes[c_idx].fetch_add(
                            (bodies[idx].len() + reply_body.len()) as u64,
                            Ordering::Relaxed,
                        );
                    }
                    let bound = reservation
                        .ok_or_else(|| (idx, invalid("missing query reservation")))?
                        .bind(reply_body)
                        .map_err(|err| (idx, io::Error::from(err)))?;
                    results[idx] = Some((sent_at[idx].unwrap_or_else(Instant::now), bound));
                    completed += 1;
                }
                Err(err)
                    if retryable
                        && !retried[idx]
                        && is_connection_closed_err(&err)
                        && !cancel.is_some_and(|flag| flag.load(Ordering::Relaxed))
                        && Instant::now() < deadline =>
                {
                    retried[idx] = true;
                    pending.push_front(idx);
                }
                Err(err) => return Err((idx, err)),
            }
        }

        Ok(results
            .into_iter()
            .map(|item| item.expect("all pipelined replies completed"))
            .collect())
    }

    fn read_tokens(&self, target: u64) -> Arc<ReadTokenPool> {
        let mut state = self.mux.state.lock();
        Arc::clone(
            state
                .read_tokens
                .entry(target)
                .or_insert_with(|| Arc::new(ReadTokenPool::new(MAX_PIPELINED_READS_PER_LINK))),
        )
    }

    #[cfg(test)]
    pub(crate) fn read_token_stats(&self, target: u64) -> (usize, usize, usize) {
        self.mux
            .state
            .lock()
            .read_tokens
            .get(&target)
            .map_or((0, 0, 0), |pool| pool.stats())
    }

    /// Calls with a caller-chosen deadline instead of the method's default.
    pub(crate) fn call_with_timeout<Q: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        timeout: Duration,
    ) -> io::Result<R> {
        decode_reply(&self.call_bytes_with_timeout(target, method, request, timeout)?)
    }

    /// Calls with a caller-chosen deadline and returns the raw reply body.
    pub(crate) fn call_bytes_with_timeout<Q: Serialize + ?Sized>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        timeout: Duration,
    ) -> io::Result<Vec<u8>> {
        let frame = self.encode_json(method, request)?;
        self.exchange(target, frame, timeout, None, None)
            .map(|(body, _)| body)
    }

    #[cfg(test)]
    pub(crate) fn call_raw<R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        payload: &[u8],
    ) -> io::Result<R> {
        let frame = self.encode_raw(method, payload)?;
        self.call_frame(target, frame)
    }

    pub(crate) fn call_frame<R: DeserializeOwned>(
        &self,
        target: u64,
        frame: Frame,
    ) -> io::Result<R> {
        decode_reply(&self.call_frame_bytes(target, frame)?)
    }

    /// Sends `frame` from a blocking thread and returns the raw reply body.
    pub(crate) fn call_frame_bytes(&self, target: u64, frame: Frame) -> io::Result<Vec<u8>> {
        let timeout = client_timeout(frame.method);
        self.exchange(target, frame, timeout, None, None)
            .map(|(body, _)| body)
    }

    #[cfg(test)]
    pub(crate) async fn call_async<Q: Serialize, R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        timeout: Duration,
    ) -> io::Result<R> {
        let frame = self.encode_json(method, request)?;
        self.call_frame_async(target, frame, timeout).await
    }

    /// Sends `frame` from async code and returns before `timeout`.
    pub(crate) async fn call_frame_async<R: DeserializeOwned>(
        &self,
        target: u64,
        frame: Frame,
        timeout: Duration,
    ) -> io::Result<R> {
        let deadline = tokio::time::Instant::now() + timeout;
        let Frame { method, body } = frame;
        let body = Bytes::from(body);
        let mut retry = is_retryable(method);
        loop {
            let (tx, rx) = oneshot::channel();
            let mut started = self.start(target, method, &body, Waiter::Async(tx))?;
            let result = match tokio::time::timeout_at(deadline, rx).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(lost()),
                Err(_) => return Err(timed_out()),
            };
            started.armed = false;
            match result {
                Err(err)
                    if retry
                        && is_connection_closed_err(&err)
                        && tokio::time::Instant::now() < deadline =>
                {
                    retry = false;
                }
                result => return decode_reply(&result?),
            }
        }
    }

    fn exchange(
        &self,
        target: u64,
        frame: Frame,
        timeout: Duration,
        memory: Option<&Arc<QueryMemory>>,
        cancel: Option<&AtomicBool>,
    ) -> io::Result<Received> {
        let deadline = Instant::now() + timeout;
        let Frame { method, body } = frame;
        let body = Bytes::from(body);
        let mut retry = is_retryable(method);
        loop {
            if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                return Err(rpc_cancelled());
            }
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let mut started =
                self.start(target, method, &body, Waiter::Sync(tx, memory.cloned()))?;
            let result = if let Some(flag) = cancel {
                loop {
                    if flag.load(Ordering::Relaxed) {
                        // Dropping `started` while armed sends `KIND_CANCEL`.
                        return Err(rpc_cancelled());
                    }
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Err(timed_out());
                    }
                    match rx.recv_timeout(rem.min(CANCEL_POLL_STEP)) {
                        Ok(result) => break result,
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break Err(lost()),
                    }
                }
            } else {
                match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                    Ok(result) => result,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => return Err(timed_out()),
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(lost()),
                }
            };
            started.armed = false;
            match result {
                Err(err)
                    if retry
                        && is_connection_closed_err(&err)
                        && !cancel.is_some_and(|flag| flag.load(Ordering::Relaxed))
                        && Instant::now() < deadline =>
                {
                    retry = false;
                }
                result => {
                    let counter = match method {
                        READ | READ_BATCH => Some(0),
                        READ_PARTIAL_RATE | READ_WINDOW_NODE => Some(1),
                        VERIFY | VERIFY_BATCH => Some(2),
                        _ => None,
                    };
                    if let (Some(index), Ok((reply, _))) = (counter, &result) {
                        self.mux.read_bytes[index]
                            .fetch_add((body.len() + reply.len()) as u64, Ordering::Relaxed);
                    }
                    return result;
                }
            }
        }
    }

    pub(crate) fn read_cancelled_before_dispatch(&self) -> u64 {
        self.mux
            .read_cancelled_before_dispatch
            .load(Ordering::Relaxed)
    }

    pub(crate) fn read_body_bytes(&self) -> [u64; 3] {
        self.mux
            .read_bytes
            .each_ref()
            .map(|v| v.load(Ordering::Relaxed))
    }

    /// A proof names a process and one live Data link. Never let a reconnect
    /// between selecting the lane and reading the reply inherit the old proof.
    pub(crate) fn warm_data(&self, target: u64, timeout: Duration) -> io::Result<(u128, u64)> {
        let link = self.link(target, Lane::Data)?;
        let receipts: Vec<serde_json::Value> =
            self.call_with_timeout(target, REPLICATE, &[] as &[u8], timeout)?;
        if !receipts.is_empty() || !link.shared.is_alive() {
            return Err(lost());
        }
        Ok((self.mux.instance, link.generation))
    }

    /// Opens a stream on the live connection of the method's lane.
    fn start(
        &self,
        target: u64,
        method: u8,
        body: &Bytes,
        mut waiter: Waiter,
    ) -> io::Result<Started> {
        for _ in 0..2 {
            let link = self.link(target, lane(method))?;
            match link.open(method, body.clone(), waiter) {
                Ok(stream) => {
                    return Ok(Started {
                        link,
                        stream,
                        armed: true,
                    })
                }
                // The connection closed meanwhile; the next lookup replaces it.
                Err(returned) => waiter = returned,
            }
        }
        Err(lost())
    }

    fn link(&self, target: u64, lane: Lane) -> io::Result<Arc<Link>> {
        let addr = self.addr(target)?;
        let mut state = self.mux.state.lock();
        if let Some(link) = state.links.get(&(target, lane)) {
            if link.shared.is_alive() {
                return Ok(Arc::clone(link));
            }
        }
        let handle = match &state.runtime {
            Some(runtime) => runtime.handle().clone(),
            None => {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(IO_THREADS)
                    .thread_name("hourwing-peer-io")
                    .enable_all()
                    .build()?;
                let handle = runtime.handle().clone();
                state.runtime = Some(runtime);
                handle
            }
        };
        let generation = self.mux.opened.fetch_add(1, Ordering::Relaxed) + 1;
        let link = Link::spawn(
            generation,
            &handle,
            addr,
            target,
            Arc::clone(&self.tls),
            Arc::clone(&self.allowlist),
            self.mux.keepalive,
        );
        state.links.insert((target, lane), Arc::clone(&link));
        Ok(link)
    }

    #[cfg(test)]
    pub async fn serve<F, Fut>(self, listener: TcpListener, handle: F)
    where
        F: Fn(u64, u8, PeerBody) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>, String>> + Send + 'static,
    {
        self.serve_with(listener, handle, LIMITS).await
    }

    pub(crate) async fn serve_budgeted<F, Fut>(
        self,
        listener: TcpListener,
        read_slots: usize,
        query_bytes: usize,
        handle: F,
    ) where
        F: Fn(u64, u8, PeerBody) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Reply> + Send + 'static,
    {
        // Keep Raft, replication, and write progress independent of read admission.
        // Admit read_slots + read_waiters at transport level so the storage
        // scheduler's per-ScopeId weighted fair queue enforces `read_slots`
        // fairly instead of blocking blindly FIFO before decoding the scope.
        // Also scale outbound reply budgets with the node's query memory budget
        // so one slow consumer cannot pin all node query memory.
        let conn_outbound_bytes = (query_bytes / 4).clamp(2 << 20, LIMITS.conn_outbound_bytes);
        let server_outbound_bytes = (query_bytes / 2).clamp(4 << 20, LIMITS.server_outbound_bytes);
        let limits = Limits {
            reads: read_slots
                .saturating_add(LIMITS.read_waiters)
                .clamp(1, LIMITS.reads + LIMITS.read_waiters),
            read_waiters: 0,
            conn_outbound_bytes,
            server_outbound_bytes,
            ..LIMITS
        };
        self.serve_with(listener, handle, limits).await
    }

    async fn serve_with<F, Fut, T>(self, listener: TcpListener, handle: F, limits: Limits)
    where
        F: Fn(u64, u8, PeerBody) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<T, String>> + Send + 'static,
        T: Into<Bytes> + 'static,
    {
        let handler: Handler = Arc::new(move |sender, method, body| {
            let call = handle(sender, method, body);
            Box::pin(async move { call.await.map(Into::into) })
        });
        let server = Arc::new(Server::new(
            handler,
            self.directory.clone(),
            limits,
            Arc::clone(&self.mux.read_cancelled_before_dispatch),
        ));
        let open_sockets = Arc::new(Semaphore::new(MAX_OPEN_SOCKETS));
        let handshakes = Arc::new(Semaphore::new(HANDSHAKES));
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            while tasks.try_join_next().is_some() {}
            let Ok(open_permit) = open_sockets.clone().acquire_owned().await else {
                break;
            };
            let Ok((socket, _)) = listener.accept().await else {
                break;
            };
            // Shed excess unauthenticated handshakes after accept so idle TCP connections
            // cannot stall `listener.accept()` for authenticated peers.
            let Ok(handshake) = handshakes.clone().try_acquire_owned() else {
                drop(socket);
                continue;
            };
            let _ = socket.set_nodelay(true);
            let tls = Arc::clone(&self.tls);
            let server = Arc::clone(&server);
            tasks.spawn(async move {
                let _open_permit = open_permit;
                let Some((stream, sender, peer)) =
                    accept_peer(tls.acceptor(), socket, &server).await
                else {
                    return;
                };
                drop(handshake);
                let _ = server.connection(stream, sender, tls.watch(peer)).await;
            });
        }
    }
}

#[cfg(test)]
impl PeerRpc {
    fn with_keepalive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.mux = Arc::new(Mux::new(Keepalive { interval, timeout }));
        self
    }

    fn links_opened(&self) -> u64 {
        self.mux.opened.load(Ordering::Relaxed)
    }
}

/// A stream a caller waits on; dropping it before the reply cancels the stream.
struct Started {
    link: Arc<Link>,
    stream: u32,
    armed: bool,
}

impl Drop for Started {
    fn drop(&mut self) {
        if self.armed {
            self.link.cancel(self.stream);
        }
    }
}

type Received = (Vec<u8>, Option<QueryReservation>);

enum Waiter {
    Sync(
        std::sync::mpsc::SyncSender<io::Result<Received>>,
        Option<Arc<QueryMemory>>,
    ),
    IndexedSync(
        usize,
        std::sync::mpsc::Sender<(usize, io::Result<Received>)>,
        Option<Arc<QueryMemory>>,
    ),
    Async(oneshot::Sender<io::Result<Vec<u8>>>),
}

impl Waiter {
    fn finish(self, result: io::Result<Received>) {
        match self {
            Self::Sync(tx, _) => {
                let _ = tx.try_send(result);
            }
            Self::IndexedSync(idx, tx, _) => {
                let _ = tx.send((idx, result));
            }
            Self::Async(tx) => {
                let _ = tx.send(result.map(|(body, _)| body));
            }
        }
    }
}

struct Pending {
    method: u8,
    waiter: Waiter,
}

/// One client connection to a peer, multiplexing the streams of one lane.
struct Link {
    generation: u64,
    shared: Arc<LinkShared>,
    out: mpsc::UnboundedSender<Out>,
}

struct LinkShared {
    state: Mutex<LinkState>,
    next_stream: AtomicU32,
    born: Instant,
    last_frame_ms: AtomicU64,
}

struct LinkState {
    alive: bool,
    pending: HashMap<u32, Pending>,
}

impl Link {
    fn spawn(
        generation: u64,
        runtime: &tokio::runtime::Handle,
        addr: PeerAddr,
        target: u64,
        tls: Arc<PeerTls>,
        allowlist: Arc<PeerAddrAllowlist>,
        keepalive: Keepalive,
    ) -> Arc<Self> {
        let (out, rx) = mpsc::unbounded_channel();
        let shared = Arc::new(LinkShared {
            state: Mutex::new(LinkState {
                alive: true,
                pending: HashMap::new(),
            }),
            next_stream: AtomicU32::new(1),
            born: Instant::now(),
            last_frame_ms: AtomicU64::new(0),
        });
        runtime.spawn(run_link(
            addr,
            target,
            tls,
            allowlist,
            keepalive,
            Arc::clone(&shared),
            out.clone(),
            rx,
        ));
        Arc::new(Self {
            generation,
            shared,
            out,
        })
    }

    /// Registers a stream and queues its request; hands the waiter back once the link closed.
    fn open(&self, method: u8, body: Bytes, waiter: Waiter) -> Result<u32, Waiter> {
        let stream = {
            let mut state = self.shared.state.lock();
            if !state.alive {
                return Err(waiter);
            }
            let mut stream = self.shared.next_stream.fetch_add(1, Ordering::Relaxed);
            while stream == 0 || state.pending.contains_key(&stream) {
                stream = self.shared.next_stream.fetch_add(1, Ordering::Relaxed);
            }
            state.pending.insert(stream, Pending { method, waiter });
            stream
        };
        let _ = self.out.send(Out::Message {
            stream,
            method: Some(method),
            body,
            grant: needs_grant(method),
            permit: None,
        });
        Ok(stream)
    }

    fn cancel(&self, stream: u32) {
        if self.shared.take(stream).is_some() {
            let _ = self.out.send(Out::Abandon {
                stream,
                always: true,
            });
        }
    }
}

impl LinkShared {
    fn is_alive(&self) -> bool {
        self.state.lock().alive
    }

    fn touch(&self) {
        let now = self.born.elapsed().as_millis() as u64;
        self.last_frame_ms.store(now, Ordering::Relaxed);
    }

    fn quiet(&self) -> Duration {
        let last = Duration::from_millis(self.last_frame_ms.load(Ordering::Relaxed));
        self.born.elapsed().saturating_sub(last)
    }

    fn reply_target(&self, stream: u32) -> Option<(u8, Option<QueryReservation>)> {
        self.state.lock().pending.get(&stream).map(|p| {
            let reservation = match &p.waiter {
                Waiter::Sync(_, Some(memory)) | Waiter::IndexedSync(_, _, Some(memory)) => {
                    Some(memory.reservation())
                }
                _ => None,
            };
            (p.method, reservation)
        })
    }

    fn take(&self, stream: u32) -> Option<Pending> {
        self.state.lock().pending.remove(&stream)
    }

    fn fail(&self, error: &io::Error) {
        let pending = {
            let mut state = self.state.lock();
            state.alive = false;
            std::mem::take(&mut state.pending)
        };
        for pending in pending.into_values() {
            let error = io::Error::new(error.kind(), format!("peer connection lost: {error}"));
            pending.waiter.finish(Err(error));
        }
    }
}

type ClientTls = tokio_rustls::client::TlsStream<BufReader<TcpStream>>;
type ServerTls = tokio_rustls::server::TlsStream<BufReader<TcpStream>>;

#[allow(clippy::too_many_arguments)]
async fn run_link(
    addr: PeerAddr,
    target: u64,
    tls: Arc<PeerTls>,
    allowlist: Arc<PeerAddrAllowlist>,
    keepalive: Keepalive,
    shared: Arc<LinkShared>,
    out: mpsc::UnboundedSender<Out>,
    rx: mpsc::UnboundedReceiver<Out>,
) {
    let error = match drive_link(addr, target, &tls, &allowlist, keepalive, &shared, out, rx).await
    {
        Ok(()) => io::Error::new(io::ErrorKind::ConnectionAborted, "peer connection closed"),
        Err(error) => error,
    };
    shared.fail(&error);
}

#[allow(clippy::too_many_arguments)]
async fn drive_link(
    addr: PeerAddr,
    target: u64,
    tls: &Arc<PeerTls>,
    allowlist: &PeerAddrAllowlist,
    keepalive: Keepalive,
    shared: &Arc<LinkShared>,
    out: mpsc::UnboundedSender<Out>,
    rx: mpsc::UnboundedReceiver<Out>,
) -> io::Result<()> {
    let stream = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        connect_peer(&addr, target, tls.client(), allowlist),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "peer connection timed out"))?
    .inspect_err(peer_tls::note_handshake_error)?;
    let mut revocation = tls.watch(peer_certificate(stream.get_ref().1.peer_certificates())?);
    shared.touch();
    let (rd, wr) = tokio::io::split(stream);
    let mut reader = AbortOnDrop(tokio::spawn(read_replies(
        rd,
        Arc::clone(shared),
        out.clone(),
    )));
    let mut writer = AbortOnDrop(tokio::spawn(write_frames(wr, rx)));
    let mut tick = tokio::time::interval(keepalive.interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            joined = &mut reader.0 => break joined.map_err(io::Error::other).and_then(|r| r),
            joined = &mut writer.0 => break joined.map_err(io::Error::other).and_then(|r| r),
            () = revocation.revoked() => {
                tracing::warn!(peer = %format_args!("node-{target}"), "closed a peer connection: the CRL revokes the peer's certificate");
                break Err(revoked_peer());
            }
            _ = tick.tick() => {
                if shared.quiet() >= keepalive.timeout {
                    break Err(io::Error::new(io::ErrorKind::TimedOut, "peer stopped answering"));
                }
                let _ = out.send(Out::Signal { stream: 0, kind: KIND_PING });
            }
        }
    }
}

/// The certificate the other side of a TLS connection presented.
fn peer_certificate(
    chain: Option<&[CertificateDer<'static>]>,
) -> io::Result<CertificateDer<'static>> {
    chain
        .and_then(<[_]>::first)
        .cloned()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "peer presented no certificate"))
}

fn revoked_peer() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "the CRL revokes the peer's certificate",
    )
}

/// Aborts a connection task when its owner ends, so the socket always closes with it.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn connect_peer(
    addr: &PeerAddr,
    target: u64,
    config: Arc<rustls::ClientConfig>,
    allowlist: &PeerAddrAllowlist,
) -> io::Result<ClientTls> {
    let socket = addr.connect_with(allowlist).await?;
    let _ = socket.set_nodelay(true);
    // Batch small TLS record reads from the kernel.
    let socket = BufReader::with_capacity(64 << 10, socket);
    let mut tls = tokio_rustls::TlsConnector::from(config)
        .connect(PeerIdentity::Node(target).server_name()?, socket)
        .await?;
    offer_versions(&mut tls, target, peer_protocol()).await?;
    Ok(tls)
}

/// Client side of the version handshake: sends the preface and the versions this build speaks,
/// and returns the version the server picked.
async fn offer_versions<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    target: u64,
    ours: VersionRange,
) -> io::Result<u16> {
    let mut hello = [0u8; HELLO_LEN];
    hello[..PREFACE.len()].copy_from_slice(PREFACE);
    hello[PREFACE.len()..PREFACE.len() + 2].copy_from_slice(&ours.min.to_be_bytes());
    hello[PREFACE.len() + 2..].copy_from_slice(&ours.max.to_be_bytes());
    stream.write_all(&hello).await?;
    stream.flush().await?;
    let mut answer = [0u8; ANSWER_LEN];
    if let Err(error) = stream.read_exact(&mut answer).await {
        return Err(if error.kind() == io::ErrorKind::UnexpectedEof {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "node-{target} closed the connection during the version handshake; it may run a build without peer protocol negotiation"
                ),
            )
        } else {
            error
        });
    }
    let [v0, v1, min0, min1, max0, max1] = answer;
    let picked = u16::from_be_bytes([v0, v1]);
    let theirs = VersionRange {
        min: u16::from_be_bytes([min0, min1]),
        max: u16::from_be_bytes([max0, max1]),
    };
    if !(ours.contains(picked) && theirs.contains(picked)) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("node-{target} speaks peer protocol {theirs}; this build speaks {ours}"),
        ));
    }
    Ok(picked)
}

/// Why a server refused a connection during the version handshake.
#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    /// The connection began with other bytes, as builds before negotiation (`HWPEER05`) send.
    Preface([u8; PREFACE.len()]),
    /// The two builds share no peer protocol version.
    Versions {
        theirs: VersionRange,
        ours: VersionRange,
    },
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Preface(bytes) => write!(
                f,
                "it began with {:?} instead of the peer preface, as builds without peer protocol negotiation do; upgrading from such a build restarts every process at once",
                bytes.escape_ascii().to_string()
            ),
            Self::Versions { theirs, ours } => write!(
                f,
                "it speaks peer protocol {theirs}, and this build speaks {ours}; upgrade the older process"
            ),
        }
    }
}

/// Server side of the version handshake: reads the preface and the client's versions and answers
/// with the newest version both speak, or with 0 when they share none. A connection that does not
/// start with the preface, such as one from a build before negotiation, gets no answer.
async fn pick_version<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    ours: VersionRange,
) -> io::Result<Result<u16, Refusal>> {
    let mut preface = [0u8; PREFACE.len()];
    stream.read_exact(&mut preface).await?;
    if &preface != PREFACE {
        return Ok(Err(Refusal::Preface(preface)));
    }
    let mut offered = [0u8; HELLO_LEN - PREFACE.len()];
    stream.read_exact(&mut offered).await?;
    let theirs = VersionRange {
        min: u16::from_be_bytes([offered[0], offered[1]]),
        max: u16::from_be_bytes([offered[2], offered[3]]),
    };
    let picked = ours.newest_common(theirs);
    let mut answer = [0u8; ANSWER_LEN];
    answer[..2].copy_from_slice(&picked.unwrap_or(0).to_be_bytes());
    answer[2..4].copy_from_slice(&ours.min.to_be_bytes());
    answer[4..].copy_from_slice(&ours.max.to_be_bytes());
    stream.write_all(&answer).await?;
    stream.flush().await?;
    Ok(picked.ok_or(Refusal::Versions { theirs, ours }))
}

/// Logs refused handshakes, at most once a minute for each sender, because a refused peer retries
/// every second.
#[derive(Default)]
struct Refusals(Mutex<HashMap<u64, Instant>>);

impl Refusals {
    fn log(&self, sender: u64, refusal: &Refusal) {
        let now = Instant::now();
        {
            let mut logged = self.0.lock();
            if logged
                .get(&sender)
                .is_some_and(|at| now.duration_since(*at) < Duration::from_secs(60))
            {
                return;
            }
            logged.insert(sender, now);
        }
        let peer = match sender {
            GATEWAY_SENDER_ID => "a gateway".to_owned(),
            id => format!("node-{id}"),
        };
        tracing::warn!(%peer, reason = %refusal, "refused a peer connection");
    }
}

async fn read_replies<R: AsyncRead + Unpin>(
    mut rd: R,
    shared: Arc<LinkShared>,
    out: mpsc::UnboundedSender<Out>,
) -> io::Result<()> {
    let mut incoming: HashMap<u32, Inbound> = HashMap::new();
    loop {
        let (stream, kind, len) = read_header(&mut rd).await?;
        shared.touch();
        match kind {
            KIND_REPLY => {
                if len < REPLY_PREFIX_LEN || incoming.contains_key(&stream) {
                    return Err(invalid("invalid peer reply frame"));
                }
                let total = rd.read_u32().await? as usize;
                let chunk = len - REPLY_PREFIX_LEN;
                let target = shared.reply_target(stream);
                if total == 0
                    || total > target.as_ref().map_or(MAX_BODY, |(m, _)| reply_limit(*m))
                    || chunk > total
                {
                    return Err(invalid("invalid peer reply length"));
                }
                // A reply for a stream its caller gave up on is read and dropped.
                let mut inbound = match target {
                    Some((_, mut reservation)) => {
                        if reservation.as_mut().is_some_and(|r| r.add(total).is_err()) {
                            // Refuse only this stream. Drain its frames without buffering them.
                            if let Some(pending) = shared.take(stream) {
                                pending.waiter.finish(Err(io::Error::other(QUERY_BUSY)));
                            }
                            Inbound::Discard { remaining: total }
                        } else {
                            Inbound::Body {
                                total,
                                body: Vec::new(),
                                reservation,
                            }
                        }
                    }
                    None => Inbound::Discard { remaining: total },
                };
                if inbound.receive(&mut rd, chunk).await? {
                    complete_reply(&shared, &out, stream, inbound);
                } else {
                    incoming.insert(stream, inbound);
                }
            }
            KIND_DATA => {
                let inbound = incoming
                    .get_mut(&stream)
                    .ok_or_else(|| invalid("peer data for an unknown stream"))?;
                if inbound.receive(&mut rd, len).await? {
                    if let Some(inbound) = incoming.remove(&stream) {
                        complete_reply(&shared, &out, stream, inbound);
                    }
                }
            }
            KIND_GRANT if len == 0 => {
                let _ = out.send(Out::Granted(stream));
            }
            KIND_PONG if len == 0 => {}
            _ => return Err(invalid("unexpected peer frame")),
        }
    }
}

fn complete_reply(
    shared: &LinkShared,
    out: &mpsc::UnboundedSender<Out>,
    stream: u32,
    inbound: Inbound,
) {
    if let (
        Inbound::Body {
            body, reservation, ..
        },
        Some(pending),
    ) = (inbound, shared.take(stream))
    {
        pending.waiter.finish(Ok((body, reservation)));
    }
    // A server may answer before it read the whole request, e.g. when it is busy.
    let _ = out.send(Out::Abandon {
        stream,
        always: false,
    });
}

/// The body of a stream being received, or the bytes of one that is dropped.
enum Inbound {
    Body {
        total: usize,
        body: Vec<u8>,
        reservation: Option<QueryReservation>,
    },
    Discard {
        remaining: usize,
    },
}

impl Inbound {
    /// Reads `n` more body bytes and reports whether the body is complete.
    async fn receive<R: AsyncRead + Unpin>(&mut self, rd: &mut R, n: usize) -> io::Result<bool> {
        match self {
            Self::Body { total, body, .. } => {
                if n > *total - body.len() {
                    return Err(invalid("peer frame exceeds its body length"));
                }
                if n == 0 {
                    return Ok(body.len() == *total);
                }
                if body.capacity() == 0 {
                    body.reserve_exact(*total);
                }
                let start = body.len();
                body.resize(start + n, 0);
                rd.read_exact(&mut body[start..]).await?;
                Ok(body.len() == *total)
            }
            Self::Discard { remaining } => {
                if n > *remaining {
                    return Err(invalid("peer frame exceeds its body length"));
                }
                skip(rd, n).await?;
                *remaining -= n;
                Ok(*remaining == 0)
            }
        }
    }
}

async fn skip<R: AsyncRead + Unpin>(rd: &mut R, mut n: usize) -> io::Result<()> {
    let mut scratch = [0u8; 8 << 10];
    while n > 0 {
        let step = n.min(scratch.len());
        rd.read_exact(&mut scratch[..step]).await?;
        n -= step;
    }
    Ok(())
}

async fn read_header<R: AsyncRead + Unpin>(rd: &mut R) -> io::Result<(u32, u8, usize)> {
    let mut head = [0u8; FRAME_HEADER_LEN];
    rd.read_exact(&mut head).await?;
    let stream = u32::from_be_bytes([head[0], head[1], head[2], head[3]]);
    let len = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) as usize;
    if len > MAX_FRAME {
        return Err(invalid("oversized peer frame"));
    }
    Ok((stream, head[4], len))
}

/// Work for the writer of one connection.
enum Out {
    /// A request (with its method) or a reply body.
    Message {
        stream: u32,
        method: Option<u8>,
        body: Bytes,
        grant: bool,
        permit: Option<OutboundPermit>,
    },
    /// An empty control frame.
    Signal { stream: u32, kind: u8 },
    /// The server reserved memory for the parked body of `stream`.
    Granted(u32),
    /// `stream` ended: drop what is left of its request, telling the server when it already saw
    /// the stream and either part of the body is unsent or `always` is set.
    Abandon { stream: u32, always: bool },
}

struct Outgoing {
    stream: u32,
    method: Option<u8>,
    // Field order matters: `body` drops before `permit` so heap/QueryMemory
    // releases before outbound byte counters decrement and wake waiters.
    body: Bytes,
    offset: usize,
    head_sent: bool,
    grant: bool,
    permit: Option<OutboundPermit>,
}

struct CompletedReply {
    // Field order matters: `_body` drops before `_permit`.
    _body: Bytes,
    _permit: Option<OutboundPermit>,
}

/// Messages waiting to be written, interleaved chunk by chunk.
/// Small messages (`<= CHUNK`, e.g. alerting replies, replication acks, small
/// writes) are prioritized ahead of multi-chunk bulk scan replies with bounded
/// anti-starvation (at most `SMALL_BURST` small messages per bulk chunk).
#[derive(Default)]
struct CompletedCounts {
    data: usize,
    ctrl: usize,
    backfill: usize,
}

#[derive(Default)]
struct Outbox {
    signals: VecDeque<(u32, u8)>,
    small: VecDeque<Outgoing>,
    active: VecDeque<Outgoing>,
    parked: HashMap<u32, Outgoing>,
    small_streak: usize,
}

const SMALL_BURST: usize = 4;

impl Outbox {
    fn push(&mut self, out: Out) {
        match out {
            Out::Message {
                stream,
                method,
                body,
                grant,
                permit,
            } => {
                let is_small = method.is_none() && !grant && body.len() <= CHUNK;
                let msg = Outgoing {
                    stream,
                    method,
                    body,
                    offset: 0,
                    head_sent: false,
                    grant,
                    permit,
                };
                if is_small {
                    self.small.push_back(msg);
                } else {
                    self.active.push_back(msg);
                }
            }
            Out::Signal { stream, kind } => self.signals.push_back((stream, kind)),
            Out::Granted(stream) => {
                if let Some(mut message) = self.parked.remove(&stream) {
                    message.grant = false;
                    if message.body.len() <= CHUNK {
                        self.small.push_back(message);
                    } else {
                        self.active.push_back(message);
                    }
                }
            }
            Out::Abandon { stream, always } => {
                // `Some(seen)` while part of the request is still queued: the server needs a
                // cancel only when it has seen the stream. A request sent whole is `None`.
                let seen = if self.parked.remove(&stream).is_some() {
                    Some(true)
                } else if let Some(i) = self.small.iter().position(|m| m.stream == stream) {
                    self.small.remove(i).map(|m| m.head_sent)
                } else {
                    self.active
                        .iter()
                        .position(|m| m.stream == stream)
                        .and_then(|i| self.active.remove(i))
                        .map(|m| m.head_sent)
                };
                if seen.unwrap_or(always) {
                    self.signals.push_back((stream, KIND_CANCEL));
                }
            }
        }
    }

    /// Removes a queued server reply for `stream` if its `KIND_REPLY` header
    /// has not been framed yet, returning its owned payload and permit so
    /// callers can drop them outside locks without breaking wire framing.
    fn cancel_unsent_reply(&mut self, stream: u32) -> Option<CompletedReply> {
        if let Some(i) = self
            .small
            .iter()
            .position(|m| m.stream == stream && m.method.is_none() && !m.head_sent)
        {
            return self.small.remove(i).map(|m| CompletedReply {
                _body: m.body,
                _permit: m.permit,
            });
        }
        if let Some(i) = self
            .active
            .iter()
            .position(|m| m.stream == stream && m.method.is_none() && !m.head_sent)
        {
            return self.active.remove(i).map(|m| CompletedReply {
                _body: m.body,
                _permit: m.permit,
            });
        }
        None
    }

    fn pop_next(&mut self) -> Option<Outgoing> {
        if !self.small.is_empty() && (self.active.is_empty() || self.small_streak < SMALL_BURST) {
            self.small_streak += 1;
            return self.small.pop_front();
        }
        self.small_streak = 0;
        self.active.pop_front().or_else(|| self.small.pop_front())
    }

    /// Appends control frames, then one chunk per message in turn until `batch` is full.
    fn fill(&mut self, batch: &mut Vec<u8>) {
        let _ = self.fill_counting(batch);
    }

    /// Like [`Self::fill`], additionally reporting server reply messages whose
    /// final chunk was framed into `batch` along with their owned payloads and
    /// byte-budget permits.
    fn fill_counting(&mut self, batch: &mut Vec<u8>) -> (CompletedCounts, Vec<CompletedReply>) {
        while let Some((stream, kind)) = self.signals.pop_front() {
            put_frame(batch, stream, kind, &[], &[]);
        }
        let mut completed = CompletedCounts::default();
        let mut completed_replies = Vec::new();
        while batch.len() < BATCH {
            let Some(mut message) = self.pop_next() else {
                break;
            };
            let end = message.body.len().min(message.offset + CHUNK);
            let chunk = &message.body[message.offset..end];
            if message.head_sent {
                put_frame(batch, message.stream, KIND_DATA, &[], chunk);
            } else {
                let total = (message.body.len() as u32).to_be_bytes();
                match message.method {
                    Some(method) if message.grant => {
                        let prefix = [method, total[0], total[1], total[2], total[3]];
                        put_frame(batch, message.stream, KIND_REQUEST, &prefix, &[]);
                        message.head_sent = true;
                        self.parked.insert(message.stream, message);
                        continue;
                    }
                    Some(method) => {
                        let prefix = [method, total[0], total[1], total[2], total[3]];
                        put_frame(batch, message.stream, KIND_REQUEST, &prefix, chunk);
                    }
                    None => put_frame(batch, message.stream, KIND_REPLY, &total, chunk),
                }
                message.head_sent = true;
            }
            message.offset = end;
            if message.offset < message.body.len() {
                self.active.push_back(message);
            } else if message.method.is_none() {
                if let Some(permit) = message.permit.as_ref() {
                    match permit.bucket {
                        OutboundBucket::ControlError => completed.ctrl += 1,
                        OutboundBucket::Data => completed.data += 1,
                        OutboundBucket::Backfill => completed.backfill += 1,
                    }
                } else {
                    completed.data += 1;
                }
                completed_replies.push(CompletedReply {
                    _body: message.body,
                    _permit: message.permit,
                });
            }
        }
        (completed, completed_replies)
    }
}

fn put_frame(batch: &mut Vec<u8>, stream: u32, kind: u8, prefix: &[u8], payload: &[u8]) {
    batch.extend_from_slice(&stream.to_be_bytes());
    batch.push(kind);
    batch.extend_from_slice(&((prefix.len() + payload.len()) as u32).to_be_bytes());
    batch.extend_from_slice(prefix);
    batch.extend_from_slice(payload);
}

async fn write_frames<W: AsyncWrite + Unpin>(
    mut wr: W,
    mut rx: mpsc::UnboundedReceiver<Out>,
) -> io::Result<()> {
    use std::task::Poll;

    let mut outbox = Outbox::default();
    let mut batch = Vec::with_capacity(BATCH + FRAME_HEADER_LEN + MAX_FRAME);
    let mut unflushed = false;
    loop {
        // Later producers must not keep extending this drain or park the I/O thread
        // in try_recv while publishing a slot. On a cooperative yield, resume the
        // same batch so an already queued cancellation still precedes framing.
        for _ in 0..rx.len() {
            let next = std::future::poll_fn(|cx| match rx.poll_recv(cx) {
                Poll::Pending if tokio::task::coop::has_budget_remaining() => Poll::Ready(None),
                poll => poll,
            })
            .await;
            let Some(out) = next else { break };
            outbox.push(out);
        }
        outbox.fill(&mut batch);
        if !batch.is_empty() {
            wr.write_all(&batch).await?;
            batch.clear();
            unflushed = true;
            continue;
        }
        if unflushed {
            wr.flush().await?;
            unflushed = false;
            continue;
        }
        match rx.recv().await {
            Some(out) => outbox.push(out),
            None => return Ok(()),
        }
    }
}

const MAX_PENDING_SIGNALS: usize = 1024;
/// Maximum serialized wire size of an error reply envelope `{"Err":"..."}`.
const MAX_ERROR_REPLY_BYTES: usize = 1024;
const MAX_ERROR_MESSAGE_BYTES: usize = 768;
const TRUNCATED_ERROR_FALLBACK: &[u8] = br#"{"Err":"peer error (message truncated)"}"#;
/// Maximum size of a control-plane reply that uses the isolated control/error
/// outbound bucket so full data outbound budgets never starve control or error replies.
const SMALL_CONTROL_REPLY_MAX: usize = 64 << 10;
/// Per-connection hard cap on all queued and in-flight Control/Error outbound bytes.
const CONN_CONTROL_OUTBOUND_BYTES: usize = 128 << 10;
/// Server-wide Control/Error hard ceiling derived from
/// `MAX_OPEN_SOCKETS (512) * CONN_CONTROL_OUTBOUND_BYTES (128 KiB) = 64 MiB`.
/// Under any live server bounded by `MAX_OPEN_SOCKETS`, no connection can steal
/// even 1 byte from another connection's independent 128 KiB control quota;
/// the server-wide CAS guard additionally enforces this ceiling if a synthetic
/// caller bypasses the socket semaphore.
const SERVER_CONTROL_OUTBOUND_BYTES: usize = MAX_OPEN_SOCKETS * CONN_CONTROL_OUTBOUND_BYTES;
/// Per-connection hard cap on queued Control/Error outbound messages.
const CONN_CONTROL_OUTBOUND_MESSAGES: usize = 128;
/// Maximum concurrent `BACKFILL` handlers admitted on one storage server.
const BACKFILL_SLOTS: usize = 2;
/// Per-connection hard cap on queued and in-flight `BACKFILL` outbound bytes
/// (`MAX_BODY = 96 MiB`, matching the single-page backfill wire limit).
const CONN_BACKFILL_OUTBOUND_BYTES: usize = MAX_BODY;
/// Server-wide hard cap on queued and in-flight `BACKFILL` outbound bytes
/// (`BACKFILL_SLOTS * MAX_BODY = 192 MiB`), aligned with `Server::backfills`.
const SERVER_BACKFILL_OUTBOUND_BYTES: usize = BACKFILL_SLOTS * MAX_BODY;
/// Per-connection hard cap on queued `BACKFILL` outbound messages.
const CONN_BACKFILL_OUTBOUND_MESSAGES: usize = 4;

const _: () = {
    assert!(CONN_BACKFILL_OUTBOUND_BYTES >= MAX_BODY);
    assert!(CONN_BACKFILL_OUTBOUND_BYTES <= SERVER_BACKFILL_OUTBOUND_BYTES);
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum OutboundBucket {
    Data,
    ControlError,
    Backfill,
}

/// Acyclic byte accounting shared between `ConnOutbound` and RAII `OutboundPermit`s.
/// Holds no references back to `ConnOutbound` or `Outbox`, preventing reference cycles
/// and lock re-entrancy on drop.
/// Each bucket maintains exactly one per-connection atomic counter and one server-wide
/// atomic counter updated via `fetch_update` (CAS), avoiding any secondary total counter race.
struct OutboundAccounting {
    conn_data_used: AtomicUsize,
    conn_data_limit: usize,
    server_data_used: Arc<AtomicUsize>,
    server_data_limit: usize,
    conn_ctrl_used: AtomicUsize,
    conn_ctrl_limit: usize,
    server_ctrl_used: Arc<AtomicUsize>,
    server_ctrl_limit: usize,
    conn_backfill_used: AtomicUsize,
    conn_backfill_limit: usize,
    server_backfill_used: Arc<AtomicUsize>,
    server_backfill_limit: usize,
    conn_space: tokio::sync::Notify,
}

fn try_reserve_atomic(used: &AtomicUsize, limit: usize, bytes: usize) -> bool {
    if bytes > limit {
        return false;
    }
    if bytes == 0 {
        return true;
    }
    used.fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
        let next = cur.checked_add(bytes)?;
        (next <= limit).then_some(next)
    })
    .is_ok()
}

impl OutboundAccounting {
    fn try_reserve_data(self: &Arc<Self>, bytes: usize) -> Option<OutboundPermit> {
        if !try_reserve_atomic(&self.conn_data_used, self.conn_data_limit, bytes) {
            return None;
        }
        if !try_reserve_atomic(&self.server_data_used, self.server_data_limit, bytes) {
            if bytes > 0 {
                self.conn_data_used.fetch_sub(bytes, Ordering::AcqRel);
            }
            return None;
        }
        Some(OutboundPermit {
            accounting: Arc::clone(self),
            bucket: OutboundBucket::Data,
            bytes,
        })
    }

    fn try_reserve_ctrl(self: &Arc<Self>, bytes: usize) -> Option<OutboundPermit> {
        if !try_reserve_atomic(&self.conn_ctrl_used, self.conn_ctrl_limit, bytes) {
            return None;
        }
        if !try_reserve_atomic(&self.server_ctrl_used, self.server_ctrl_limit, bytes) {
            if bytes > 0 {
                self.conn_ctrl_used.fetch_sub(bytes, Ordering::AcqRel);
            }
            return None;
        }
        Some(OutboundPermit {
            accounting: Arc::clone(self),
            bucket: OutboundBucket::ControlError,
            bytes,
        })
    }

    fn try_reserve_backfill(self: &Arc<Self>, bytes: usize) -> Option<OutboundPermit> {
        if !try_reserve_atomic(&self.conn_backfill_used, self.conn_backfill_limit, bytes) {
            return None;
        }
        if !try_reserve_atomic(
            &self.server_backfill_used,
            self.server_backfill_limit,
            bytes,
        ) {
            if bytes > 0 {
                self.conn_backfill_used.fetch_sub(bytes, Ordering::AcqRel);
            }
            return None;
        }
        Some(OutboundPermit {
            accounting: Arc::clone(self),
            bucket: OutboundBucket::Backfill,
            bytes,
        })
    }

    fn try_reserve(
        self: &Arc<Self>,
        bucket: OutboundBucket,
        bytes: usize,
    ) -> Option<OutboundPermit> {
        match bucket {
            OutboundBucket::Data => self.try_reserve_data(bytes),
            OutboundBucket::ControlError => self.try_reserve_ctrl(bytes),
            OutboundBucket::Backfill => self.try_reserve_backfill(bytes),
        }
    }
}

/// RAII byte reservation covering queued, in-flight writing, and waiting-for-slot
/// outbound reply payloads. Released strictly after the associated `Bytes` drops.
struct OutboundPermit {
    accounting: Arc<OutboundAccounting>,
    bucket: OutboundBucket,
    bytes: usize,
}

impl Drop for OutboundPermit {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        match self.bucket {
            OutboundBucket::Data => {
                self.accounting
                    .server_data_used
                    .fetch_sub(self.bytes, Ordering::AcqRel);
                self.accounting
                    .conn_data_used
                    .fetch_sub(self.bytes, Ordering::AcqRel);
            }
            OutboundBucket::ControlError => {
                self.accounting
                    .server_ctrl_used
                    .fetch_sub(self.bytes, Ordering::AcqRel);
                self.accounting
                    .conn_ctrl_used
                    .fetch_sub(self.bytes, Ordering::AcqRel);
            }
            OutboundBucket::Backfill => {
                self.accounting
                    .server_backfill_used
                    .fetch_sub(self.bytes, Ordering::AcqRel);
                self.accounting
                    .conn_backfill_used
                    .fetch_sub(self.bytes, Ordering::AcqRel);
            }
        }
        self.accounting.conn_space.notify_waiters();
    }
}

struct ReservedReply {
    // Field order matters: `body` drops before `permit`.
    body: Bytes,
    permit: OutboundPermit,
}

enum EnqueueOutcome {
    Pushed,
    MsgFull(ReservedReply),
    Closed(ReservedReply),
}

#[cfg(test)]
enum PushOutcome {
    Pushed,
    Full,
    Closed,
}

#[derive(Default)]
struct ConnOutboundState {
    outbox: Outbox,
    /// Queued data reply messages still inside `outbox`.
    queued_data_messages: usize,
    /// Queued isolated control/error reply messages still inside `outbox`.
    queued_ctrl_messages: usize,
    /// Queued isolated backfill reply messages still inside `outbox`.
    queued_backfill_messages: usize,
    closed: bool,
    overloaded: bool,
}

/// Byte-bounded outbound reply queue for one server connection.
struct ConnOutbound {
    state: Mutex<ConnOutboundState>,
    accounting: Arc<OutboundAccounting>,
    msg_limit: usize,
    write_timeout: Duration,
    wake_writer: tokio::sync::Notify,
    wake_closed: tokio::sync::Notify,
}

impl ConnOutbound {
    fn new(server: &Server) -> Arc<Self> {
        let accounting = Arc::new(OutboundAccounting {
            conn_data_used: AtomicUsize::new(0),
            conn_data_limit: server.conn_outbound_bytes,
            server_data_used: Arc::clone(&server.outbound_bytes),
            server_data_limit: server.server_outbound_bytes,
            conn_ctrl_used: AtomicUsize::new(0),
            conn_ctrl_limit: CONN_CONTROL_OUTBOUND_BYTES,
            server_ctrl_used: Arc::clone(&server.control_outbound_bytes),
            server_ctrl_limit: SERVER_CONTROL_OUTBOUND_BYTES,
            conn_backfill_used: AtomicUsize::new(0),
            conn_backfill_limit: CONN_BACKFILL_OUTBOUND_BYTES,
            server_backfill_used: Arc::clone(&server.backfill_outbound_bytes),
            server_backfill_limit: SERVER_BACKFILL_OUTBOUND_BYTES,
            conn_space: tokio::sync::Notify::new(),
        });
        Arc::new(Self {
            state: Mutex::new(ConnOutboundState::default()),
            accounting,
            msg_limit: server.conn_outbound_messages,
            write_timeout: server.write_timeout,
            wake_writer: tokio::sync::Notify::new(),
            wake_closed: tokio::sync::Notify::new(),
        })
    }

    fn data_hard_cap(&self) -> usize {
        self.accounting
            .conn_data_limit
            .min(self.accounting.server_data_limit)
    }

    fn backfill_hard_cap(&self) -> usize {
        self.accounting
            .conn_backfill_limit
            .min(self.accounting.server_backfill_limit)
    }

    fn try_reserve(&self, bucket: OutboundBucket, bytes: usize) -> Option<OutboundPermit> {
        self.accounting.try_reserve(bucket, bytes)
    }

    fn conn_space(&self) -> &tokio::sync::Notify {
        &self.accounting.conn_space
    }

    fn wake_space(&self) {
        self.accounting.conn_space.notify_waiters();
    }

    fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    #[cfg(test)]
    fn conn_data_used(&self) -> usize {
        self.accounting.conn_data_used.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn conn_ctrl_used(&self) -> usize {
        self.accounting.conn_ctrl_used.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn conn_backfill_used(&self) -> usize {
        self.accounting.conn_backfill_used.load(Ordering::Acquire)
    }

    fn is_overloaded_closed(&self) -> bool {
        self.state.lock().overloaded
    }

    fn is_conn_overloaded(&self) -> bool {
        let state = self.state.lock();
        state.closed
            || self.accounting.conn_data_used.load(Ordering::Acquire)
                >= self.accounting.conn_data_limit
            || state.queued_data_messages >= self.msg_limit
    }

    fn is_server_overloaded(&self) -> bool {
        self.accounting.server_data_used.load(Ordering::Acquire)
            >= self.accounting.server_data_limit
    }

    fn is_backfill_overloaded(&self) -> bool {
        let state = self.state.lock();
        state.closed
            || self.accounting.conn_backfill_used.load(Ordering::Acquire)
                >= self.accounting.conn_backfill_limit
            || state.queued_backfill_messages >= CONN_BACKFILL_OUTBOUND_MESSAGES
            || self.accounting.server_backfill_used.load(Ordering::Acquire)
                >= self.accounting.server_backfill_limit
    }

    fn push_signal(&self, stream: u32, kind: u8) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        if state.outbox.signals.len() >= MAX_PENDING_SIGNALS {
            drop(state);
            self.close(true);
            return;
        }
        state.outbox.push(Out::Signal { stream, kind });
        drop(state);
        self.wake_writer.notify_one();
    }

    fn try_enqueue_reserved(&self, stream: u32, reserved: ReservedReply) -> EnqueueOutcome {
        let mut state = self.state.lock();
        if state.closed {
            return EnqueueOutcome::Closed(reserved);
        }
        let bucket = reserved.permit.bucket;
        let msg_ok = match bucket {
            OutboundBucket::Data => state.queued_data_messages < self.msg_limit,
            OutboundBucket::ControlError => {
                state.queued_ctrl_messages < CONN_CONTROL_OUTBOUND_MESSAGES
            }
            OutboundBucket::Backfill => {
                state.queued_backfill_messages < CONN_BACKFILL_OUTBOUND_MESSAGES
            }
        };
        if !msg_ok {
            return EnqueueOutcome::MsgFull(reserved);
        }
        state.outbox.push(Out::Message {
            stream,
            method: None,
            body: reserved.body,
            grant: false,
            permit: Some(reserved.permit),
        });
        match bucket {
            OutboundBucket::Data => state.queued_data_messages += 1,
            OutboundBucket::ControlError => state.queued_ctrl_messages += 1,
            OutboundBucket::Backfill => state.queued_backfill_messages += 1,
        }
        drop(state);
        self.wake_writer.notify_one();
        EnqueueOutcome::Pushed
    }

    #[cfg(test)]
    fn try_push_reply(&self, stream: u32, body: Bytes, is_control: bool) -> PushOutcome {
        let bucket = if is_control && body.len() <= SMALL_CONTROL_REPLY_MAX {
            OutboundBucket::ControlError
        } else {
            OutboundBucket::Data
        };
        let Some(permit) = self.try_reserve(bucket, body.len()) else {
            return PushOutcome::Full;
        };
        match self.try_enqueue_reserved(stream, ReservedReply { body, permit }) {
            EnqueueOutcome::Pushed => PushOutcome::Pushed,
            EnqueueOutcome::MsgFull(r) => {
                drop(r);
                PushOutcome::Full
            }
            EnqueueOutcome::Closed(r) => {
                drop(r);
                PushOutcome::Closed
            }
        }
    }

    /// Bounded push for immediate admission rejection errors using this connection's
    /// independent `ControlError` quota. If this connection itself has exhausted its
    /// local 128 KiB / 128-message control quota, explicitly closes this connection
    /// instead of silently dropping the terminal error.
    fn try_push_error(&self, stream: u32, body: Bytes) {
        if self.is_closed() {
            drop(body);
            return;
        }
        let Some(permit) = self.try_reserve(OutboundBucket::ControlError, body.len()) else {
            drop(body);
            if !self.is_closed() {
                self.close(true);
            }
            return;
        };
        match self.try_enqueue_reserved(stream, ReservedReply { body, permit }) {
            EnqueueOutcome::Pushed => {}
            EnqueueOutcome::Closed(r) => drop(r),
            EnqueueOutcome::MsgFull(r) => {
                drop(r);
                self.close(true);
            }
        }
    }

    fn cancel_unsent_reply(&self, stream: u32) {
        let removed = {
            let mut state = self.state.lock();
            if state.closed {
                return;
            }
            let Some(reply) = state.outbox.cancel_unsent_reply(stream) else {
                return;
            };
            if let Some(permit) = reply._permit.as_ref() {
                match permit.bucket {
                    OutboundBucket::ControlError => {
                        state.queued_ctrl_messages = state.queued_ctrl_messages.saturating_sub(1);
                    }
                    OutboundBucket::Data => {
                        state.queued_data_messages = state.queued_data_messages.saturating_sub(1);
                    }
                    OutboundBucket::Backfill => {
                        state.queued_backfill_messages =
                            state.queued_backfill_messages.saturating_sub(1);
                    }
                }
            } else {
                state.queued_data_messages = state.queued_data_messages.saturating_sub(1);
            }
            reply
        };
        // Drops `_body` first, then `_permit` (decrementing counters & waking waiters).
        drop(removed);
        self.wake_space();
    }

    fn fill_batch(&self, batch: &mut Vec<u8>) -> Option<Vec<CompletedReply>> {
        let mut state = self.state.lock();
        if state.closed {
            return None;
        }
        let (done, done_replies) = state.outbox.fill_counting(batch);
        state.queued_data_messages = state.queued_data_messages.saturating_sub(done.data);
        state.queued_ctrl_messages = state.queued_ctrl_messages.saturating_sub(done.ctrl);
        state.queued_backfill_messages =
            state.queued_backfill_messages.saturating_sub(done.backfill);
        let freed_slots = done.data + done.ctrl + done.backfill > 0;
        drop(state);
        if freed_slots {
            self.accounting.conn_space.notify_waiters();
        }
        Some(done_replies)
    }

    fn close(&self, overloaded: bool) {
        let drained = {
            let mut state = self.state.lock();
            if state.closed {
                state.overloaded |= overloaded;
                return;
            }
            state.closed = true;
            state.overloaded |= overloaded;
            state.queued_data_messages = 0;
            state.queued_ctrl_messages = 0;
            state.queued_backfill_messages = 0;
            std::mem::take(&mut state.outbox)
        };
        // Drops every queued `Outgoing` (body first, then permit) outside locks.
        drop(drained);
        self.wake_writer.notify_waiters();
        self.wake_closed.notify_waiters();
        self.wake_space();
    }

    #[cfg(test)]
    fn try_recv_test_reply(&self) -> Option<(u32, Bytes)> {
        let (stream, body, permit) = {
            let mut state = self.state.lock();
            let msg = state.outbox.pop_next()?;
            if let Some(permit) = msg.permit.as_ref() {
                match permit.bucket {
                    OutboundBucket::ControlError => {
                        state.queued_ctrl_messages = state.queued_ctrl_messages.saturating_sub(1);
                    }
                    OutboundBucket::Data => {
                        state.queued_data_messages = state.queued_data_messages.saturating_sub(1);
                    }
                    OutboundBucket::Backfill => {
                        state.queued_backfill_messages =
                            state.queued_backfill_messages.saturating_sub(1);
                    }
                }
            } else {
                state.queued_data_messages = state.queued_data_messages.saturating_sub(1);
            }
            (msg.stream, msg.body, msg.permit)
        };
        drop(permit);
        self.wake_space();
        Some((stream, body))
    }

    #[cfg(test)]
    async fn recv_test_reply(&self) -> Option<(u32, Bytes)> {
        loop {
            let wake = self.wake_writer.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            if let Some(reply) = self.try_recv_test_reply() {
                return Some(reply);
            }
            if self.is_closed() {
                return None;
            }
            wake.await;
        }
    }
}

impl Drop for ConnOutbound {
    fn drop(&mut self) {
        self.close(false);
    }
}

async fn write_server_frames<W: AsyncWrite + Unpin>(
    mut wr: W,
    outbound: Arc<ConnOutbound>,
    write_timeout: Duration,
) -> io::Result<()> {
    let mut batch = Vec::with_capacity(BATCH + FRAME_HEADER_LEN + MAX_FRAME);
    let mut unflushed = false;
    loop {
        let wake = outbound.wake_writer.notified();
        tokio::pin!(wake);
        wake.as_mut().enable();

        let Some(done_replies) = outbound.fill_batch(&mut batch) else {
            return if outbound.is_overloaded_closed() {
                Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "peer outbound queue overloaded",
                ))
            } else {
                Ok(())
            };
        };

        if !batch.is_empty() {
            let closed = outbound.wake_closed.notified();
            tokio::pin!(closed);
            closed.as_mut().enable();
            let res = if outbound.is_closed() {
                None
            } else {
                tokio::select! {
                    biased;
                    () = closed => None,
                    res = tokio::time::timeout(write_timeout, wr.write_all(&batch)) => Some(res),
                }
            };
            batch.clear();
            // Drops `_body` (including any QueryMemory reservation) strictly
            // before `_permit` decrements byte counters and wakes waiters.
            drop(done_replies);
            match res {
                None => {
                    return if outbound.is_overloaded_closed() {
                        Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "peer outbound queue overloaded",
                        ))
                    } else {
                        Ok(())
                    };
                }
                Some(Ok(Ok(()))) => {
                    unflushed = true;
                    continue;
                }
                Some(Ok(Err(err))) => {
                    outbound.close(false);
                    return Err(err);
                }
                Some(Err(_)) => {
                    outbound.close(true);
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "peer connection write timed out",
                    ));
                }
            }
        }

        if unflushed {
            let closed = outbound.wake_closed.notified();
            tokio::pin!(closed);
            closed.as_mut().enable();
            let res = if outbound.is_closed() {
                None
            } else {
                tokio::select! {
                    biased;
                    () = closed => None,
                    res = tokio::time::timeout(write_timeout, wr.flush()) => Some(res),
                }
            };
            match res {
                None => {
                    return if outbound.is_overloaded_closed() {
                        Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "peer outbound queue overloaded",
                        ))
                    } else {
                        Ok(())
                    };
                }
                Some(Ok(Ok(()))) => {
                    unflushed = false;
                    continue;
                }
                Some(Ok(Err(err))) => {
                    outbound.close(false);
                    return Err(err);
                }
                Some(Err(_)) => {
                    outbound.close(true);
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "peer connection flush timed out",
                    ));
                }
            }
        }

        wake.await;
    }
}

type Reply = Result<Bytes, String>;
type Handler =
    Arc<dyn Fn(u64, u8, PeerBody) -> Pin<Box<dyn Future<Output = Reply> + Send>> + Send + Sync>;

/// State one server shares between its connections.
struct Server {
    handle: Handler,
    nodes: PeerDirectory,
    refusals: Refusals,
    streams_per_connection: usize,
    conn_outbound_bytes: usize,
    server_outbound_bytes: usize,
    conn_outbound_messages: usize,
    write_timeout: Duration,
    idle: Duration,
    control: Arc<Semaphore>,
    data: Arc<Semaphore>,
    primary: Arc<Semaphore>,
    primary_bytes: Arc<Semaphore>,
    decoders: Arc<Semaphore>,
    replicas: Arc<Semaphore>,
    backfills: Arc<Semaphore>,
    known_series: Arc<Semaphore>,
    governance: Arc<Semaphore>,
    governance_bytes: Arc<Semaphore>,
    reads: Arc<Semaphore>,
    read_waiters: Arc<Semaphore>,
    raft_bytes: Arc<Semaphore>,
    control_bytes: Arc<Semaphore>,
    replica_bytes: Arc<Semaphore>,
    data_bytes: Arc<Semaphore>,
    outbound_bytes: Arc<AtomicUsize>,
    control_outbound_bytes: Arc<AtomicUsize>,
    backfill_outbound_bytes: Arc<AtomicUsize>,
    read_cancelled_before_dispatch: Arc<AtomicU64>,
}

/// What a stream holds from admission until it ends.
enum Gate {
    None,
    Permit(OwnedSemaphorePermit),
    /// A read waiting for a read permit.
    Waiter(OwnedSemaphorePermit),
}

struct Running {
    _cancel: oneshot::Sender<()>,
    stream_cancel: Arc<StreamCancel>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stream_cancel.trigger();
    }
}

/// One accepted connection: its byte-bounded writer queue and the streams whose handlers run.
struct Conn {
    outbound: Arc<ConnOutbound>,
    /// Dropping a `Running` entry cancels its stream: primary writes abort,
    /// cancellable reads observe `StreamCancel`, and other streams lose their reply.
    running: Mutex<HashMap<u32, Running>>,
}

enum EncodedReply {
    Payload(Bytes),
    Error(Bytes),
}

impl Conn {
    fn new(server: &Server) -> Arc<Self> {
        Arc::new(Self {
            outbound: ConnOutbound::new(server),
            running: Mutex::new(HashMap::new()),
        })
    }

    fn encode_reply_body(method: u8, result: Reply) -> EncodedReply {
        match result {
            Ok(bytes) if bytes.is_empty() => {
                EncodedReply::Error(error_reply("empty peer response".into()))
            }
            Ok(bytes) if bytes.len() <= reply_limit(method) => EncodedReply::Payload(bytes),
            Ok(_) => EncodedReply::Error(error_reply("peer response exceeds frame limit".into())),
            Err(error) => EncodedReply::Error(error_reply(error)),
        }
    }

    fn reply_error(&self, stream: u32, error: String) {
        self.outbound.try_push_error(stream, error_reply(error));
    }

    fn remove_running(&self, stream: u32, cancel: &Arc<StreamCancel>) -> Option<Running> {
        let mut running = self.running.lock();
        if running
            .get(&stream)
            .is_some_and(|entry| Arc::ptr_eq(&entry.stream_cancel, cancel))
        {
            running.remove(&stream)
        } else {
            None
        }
    }

    /// Delivers a bounded terminal error reply on `stream` if it is still
    /// running and uncancelled; if this connection's independent control/error
    /// quota (128 KiB / 128 messages) is exhausted, closes this connection
    /// explicitly so the caller never experiences a silent terminal drop.
    /// Lock order: reserves permit outside `self.running`, then locks
    /// `self.running` -> `self.outbound.state`, and closes outside `self.running`.
    fn deliver_terminal_error_or_close(
        &self,
        stream: u32,
        cancel: &Arc<StreamCancel>,
        error: Bytes,
    ) {
        let permit = self
            .outbound
            .try_reserve(OutboundBucket::ControlError, error.len());
        let (removed, should_close, leftover) = {
            let mut running = self.running.lock();
            if !running
                .get(&stream)
                .is_some_and(|entry| Arc::ptr_eq(&entry.stream_cancel, cancel))
            {
                drop(running);
                drop(error);
                drop(permit);
                return;
            }
            let removed = running.remove(&stream);
            match permit {
                Some(permit) => match self.outbound.try_enqueue_reserved(
                    stream,
                    ReservedReply {
                        body: error,
                        permit,
                    },
                ) {
                    EnqueueOutcome::Pushed => (removed, false, None),
                    EnqueueOutcome::Closed(r) => (removed, false, Some(r)),
                    EnqueueOutcome::MsgFull(r) => (removed, true, Some(r)),
                },
                None => {
                    drop(error);
                    (removed, !self.outbound.is_closed(), None)
                }
            }
        };
        drop(leftover);
        drop(removed);
        if should_close {
            self.outbound.close(true);
        }
    }

    /// Answers a stream that its client has not cancelled, accounting every
    /// held reply byte under per-connection and server-wide outbound caps
    /// before queuing or waiting. Drops payloads immediately on cancel, close,
    /// budget exhaustion, or backpressure timeout, and never silently drops a
    /// terminal reply on a live uncancelled connection.
    async fn finish(
        &self,
        stream: u32,
        method: u8,
        cancel: &Arc<StreamCancel>,
        outcome: Option<Reply>,
    ) {
        let Some(result) = outcome else {
            drop(self.remove_running(stream, cancel));
            return;
        };
        if cancel.is_cancelled() {
            drop(result);
            drop(self.remove_running(stream, cancel));
            return;
        }

        let (bucket, body) = match Self::encode_reply_body(method, result) {
            EncodedReply::Error(bytes) => (OutboundBucket::ControlError, bytes),
            EncodedReply::Payload(bytes)
                if is_control_method(method) && bytes.len() <= SMALL_CONTROL_REPLY_MAX =>
            {
                (OutboundBucket::ControlError, bytes)
            }
            EncodedReply::Payload(bytes) if method == BACKFILL => {
                if bytes.len() > self.outbound.backfill_hard_cap() {
                    drop(bytes);
                    (
                        OutboundBucket::ControlError,
                        error_reply("peer response exceeds outbound budget".into()),
                    )
                } else {
                    (OutboundBucket::Backfill, bytes)
                }
            }
            EncodedReply::Payload(bytes) if bytes.len() > self.outbound.data_hard_cap() => {
                drop(bytes);
                (
                    OutboundBucket::ControlError,
                    error_reply("peer response exceeds outbound budget".into()),
                )
            }
            EncodedReply::Payload(bytes) => (OutboundBucket::Data, bytes),
        };

        let Some(permit) = self.outbound.try_reserve(bucket, body.len()) else {
            drop(body);
            // Data congestion or local control byte exhaustion: if this connection
            // still has local control headroom, deliver a bounded <= 1024 B BUSY;
            // otherwise close this overloaded connection explicitly and release all
            // permits without affecting any other connection.
            self.deliver_terminal_error_or_close(stream, cancel, error_reply(BUSY.into()));
            return;
        };

        let mut pending = Some(ReservedReply { body, permit });
        let backpressure_deadline = tokio::time::Instant::now() + self.outbound.write_timeout;

        loop {
            let conn_space = self.outbound.conn_space().notified();
            let closed = self.outbound.wake_closed.notified();
            tokio::pin!(conn_space);
            tokio::pin!(closed);
            conn_space.as_mut().enable();
            closed.as_mut().enable();

            // Lock order is strictly `running` -> `outbound` to prevent ABBA
            // deadlocks and close any race between `finish` and `KIND_CANCEL`.
            let retry = {
                let mut running = self.running.lock();
                if !running
                    .get(&stream)
                    .is_some_and(|entry| Arc::ptr_eq(&entry.stream_cancel, cancel))
                {
                    drop(running);
                    drop(pending);
                    return;
                }
                let reserved = pending.take().expect("pending reply missing");
                match self.outbound.try_enqueue_reserved(stream, reserved) {
                    EnqueueOutcome::Pushed => {
                        let removed = running.remove(&stream);
                        drop(running);
                        drop(removed);
                        return;
                    }
                    EnqueueOutcome::Closed(r) => {
                        let removed = running.remove(&stream);
                        drop(running);
                        drop(removed);
                        drop(r);
                        return;
                    }
                    EnqueueOutcome::MsgFull(r) => {
                        if bucket == OutboundBucket::ControlError {
                            let removed = running.remove(&stream);
                            drop(running);
                            drop(r);
                            drop(removed);
                            self.outbound.close(true);
                            return;
                        }
                        r
                    }
                }
            };
            pending = Some(retry);

            tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    drop(self.remove_running(stream, cancel));
                    drop(pending);
                    return;
                }
                () = closed => {
                    drop(self.remove_running(stream, cancel));
                    drop(pending);
                    return;
                }
                () = tokio::time::sleep_until(backpressure_deadline) => {
                    self.outbound.close(true);
                    drop(self.remove_running(stream, cancel));
                    drop(pending);
                    return;
                }
                () = conn_space => {}
            }
        }
    }
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn encode_bounded_error_vec(message: String) -> Vec<u8> {
    let mut max_msg = MAX_ERROR_MESSAGE_BYTES;
    loop {
        let candidate = if message.len() <= max_msg {
            message.clone()
        } else {
            let prefix = truncate_utf8_bytes(&message, max_msg.saturating_sub(3));
            format!("{prefix}...")
        };
        if let Ok(encoded) = serde_json::to_vec(&Result::<(), String>::Err(candidate)) {
            if encoded.len() <= MAX_ERROR_REPLY_BYTES {
                return encoded;
            }
        }
        if max_msg <= 32 {
            return TRUNCATED_ERROR_FALLBACK.to_vec();
        }
        max_msg /= 2;
    }
}

fn error_reply(message: String) -> Bytes {
    encode_bounded_error_vec(message).into()
}

/// A request body being received by the reader of a connection.
struct Receiving {
    inbound: Inbound,
    deliver: Option<oneshot::Sender<Vec<u8>>>,
    granted: Option<Arc<AtomicBool>>,
}

impl Receiving {
    fn complete(self) {
        if let (Inbound::Body { body, .. }, Some(deliver)) = (self.inbound, self.deliver) {
            let _ = deliver.send(body);
        }
    }
}

async fn accept_peer(
    acceptor: tokio_rustls::TlsAcceptor,
    socket: TcpStream,
    server: &Server,
) -> Option<(ServerTls, u64, CertificateDer<'static>)> {
    let accept = async {
        // Batch small TLS record reads from the kernel.
        let socket = BufReader::with_capacity(64 << 10, socket);
        let mut tls = acceptor
            .accept(socket)
            .await
            .inspect_err(peer_tls::note_handshake_error)
            .ok()?;
        let leaf = peer_certificate(tls.get_ref().1.peer_certificates()).ok()?;
        let sender = {
            let ids = server.nodes.read().keys().copied().collect::<Vec<_>>();
            match peer_tls::identify(&leaf, &ids)? {
                PeerIdentity::Node(id) => id,
                PeerIdentity::Gateway => GATEWAY_SENDER_ID,
            }
        };
        match pick_version(&mut tls, peer_protocol()).await.ok()? {
            Ok(_) => Some((tls, sender, leaf)),
            Err(refusal) => {
                server.refusals.log(sender, &refusal);
                None
            }
        }
    };
    tokio::time::timeout(HANDSHAKE_TIMEOUT, accept)
        .await
        .ok()
        .flatten()
}

impl Server {
    fn new(
        handle: Handler,
        nodes: PeerDirectory,
        limits: Limits,
        read_cancelled_before_dispatch: Arc<AtomicU64>,
    ) -> Self {
        let semaphore = |permits| Arc::new(Semaphore::new(permits));
        Self {
            handle,
            nodes,
            refusals: Refusals::default(),
            streams_per_connection: limits.streams_per_connection,
            conn_outbound_bytes: limits.conn_outbound_bytes,
            server_outbound_bytes: limits.server_outbound_bytes,
            conn_outbound_messages: limits.conn_outbound_messages,
            write_timeout: limits.write_timeout,
            idle: limits.idle,
            control: semaphore(limits.control),
            data: semaphore(limits.data),
            primary: semaphore(limits.primary_streams),
            primary_bytes: semaphore(limits.primary_bytes),
            decoders: semaphore(limits.decoders),
            replicas: semaphore(limits.replicas),
            backfills: semaphore(BACKFILL_SLOTS),
            known_series: semaphore(KNOWN_SERIES_SLOTS),
            governance: semaphore(GOVERNANCE_SLOTS),
            governance_bytes: semaphore(GOVERNANCE_BYTES),
            reads: semaphore(limits.reads),
            read_waiters: semaphore(limits.read_waiters),
            raft_bytes: semaphore(limits.raft_bytes),
            control_bytes: semaphore(limits.control_bytes),
            replica_bytes: semaphore(limits.replica_bytes),
            data_bytes: semaphore(limits.data_bytes),
            outbound_bytes: Arc::new(AtomicUsize::new(0)),
            control_outbound_bytes: Arc::new(AtomicUsize::new(0)),
            backfill_outbound_bytes: Arc::new(AtomicUsize::new(0)),
            read_cancelled_before_dispatch,
        }
    }

    async fn connection(
        self: Arc<Self>,
        tls: ServerTls,
        sender: u64,
        mut revocation: RevocationWatch,
    ) -> io::Result<()> {
        let (rd, wr) = tokio::io::split(tls);
        let conn = Conn::new(&self);
        let mut writer = AbortOnDrop(tokio::spawn(write_server_frames(
            wr,
            Arc::clone(&conn.outbound),
            self.write_timeout,
        )));
        let result = tokio::select! {
            result = Arc::clone(&self).read_requests(rd, sender, Arc::clone(&conn)) => result,
            joined = &mut writer.0 => joined.map_err(io::Error::other).and_then(|r| r),
            () = revocation.revoked() => {
                let peer = match sender {
                    GATEWAY_SENDER_ID => "a gateway".to_owned(),
                    id => format!("node-{id}"),
                };
                tracing::warn!(%peer, "closed a peer connection: the CRL revokes the peer's certificate");
                Err(revoked_peer())
            }
        };
        // Immediately drain queued outbound buffers and cancel every running stream outside locks.
        conn.outbound.close(false);
        let drained = std::mem::take(&mut *conn.running.lock());
        drop(drained);
        result
    }

    async fn read_requests<R: AsyncRead + Unpin>(
        self: Arc<Self>,
        mut rd: R,
        sender: u64,
        conn: Arc<Conn>,
    ) -> io::Result<()> {
        let mut receiving: HashMap<u32, Receiving> = HashMap::new();
        loop {
            // A whole frame must arrive in time, so a stalled peer cannot hold the reader.
            let frame = self.read_frame(&mut rd, sender, &conn, &mut receiving);
            tokio::time::timeout(self.idle, frame)
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "idle peer connection"))??;
        }
    }

    async fn read_frame<R: AsyncRead + Unpin>(
        self: &Arc<Self>,
        rd: &mut R,
        sender: u64,
        conn: &Arc<Conn>,
        receiving: &mut HashMap<u32, Receiving>,
    ) -> io::Result<()> {
        let (stream, kind, len) = read_header(rd).await?;
        match kind {
            KIND_REQUEST => {
                if len < REQUEST_PREFIX_LEN {
                    return Err(invalid("short peer request frame"));
                }
                let mut prefix = [0u8; REQUEST_PREFIX_LEN];
                rd.read_exact(&mut prefix).await?;
                let method = prefix[0];
                let total = u32::from_be_bytes([prefix[1], prefix[2], prefix[3], prefix[4]]);
                let total = total as usize;
                let chunk = len - REQUEST_PREFIX_LEN;
                let reused =
                    receiving.contains_key(&stream) || conn.running.lock().contains_key(&stream);
                if total == 0 || total > body_limit(method) || chunk > total || reused {
                    return Err(invalid("invalid peer request frame"));
                }
                if needs_grant(method) && chunk > 0 {
                    return Err(invalid("peer sent a body before its grant"));
                }
                let accepted = tokio::time::Instant::now();
                let Some(mut entry) = self.admit(conn, stream, sender, method, total, accepted)
                else {
                    return Ok(());
                };
                if entry.inbound.receive(rd, chunk).await? {
                    entry.complete();
                } else {
                    receiving.insert(stream, entry);
                }
            }
            KIND_DATA => {
                // The stream was cancelled or answered early: drop the rest of its body.
                let Some(entry) = receiving.get_mut(&stream) else {
                    return skip(rd, len).await;
                };
                if entry
                    .granted
                    .as_ref()
                    .is_some_and(|granted| !granted.load(Ordering::Acquire))
                {
                    return Err(invalid("peer sent a body before its grant"));
                }
                if entry.inbound.receive(rd, len).await? {
                    if let Some(entry) = receiving.remove(&stream) {
                        entry.complete();
                    }
                }
            }
            KIND_CANCEL if len == 0 => {
                receiving.remove(&stream);
                let removed = conn.running.lock().remove(&stream);
                drop(removed);
                conn.outbound.cancel_unsent_reply(stream);
            }
            KIND_PING if len == 0 => {
                conn.outbound.push_signal(stream, KIND_PONG);
            }
            _ => return Err(invalid("unexpected peer frame")),
        }
        Ok(())
    }

    /// Admits a stream without waiting, or answers it with an error. A rejected primary write
    /// never sends its body; the body of another rejected stream is read and dropped.
    fn admit(
        self: &Arc<Self>,
        conn: &Arc<Conn>,
        stream: u32,
        sender: u64,
        method: u8,
        total: usize,
        accepted: tokio::time::Instant,
    ) -> Option<Receiving> {
        let (gate, credit) = match self.gate(conn, sender, method, total) {
            Ok(admitted) => admitted,
            Err(error) => {
                conn.reply_error(stream, error);
                return (!needs_grant(method)).then_some(Receiving {
                    inbound: Inbound::Discard { remaining: total },
                    deliver: None,
                    granted: None,
                });
            }
        };
        let (deliver, body) = oneshot::channel();
        let granted = needs_grant(method).then(|| Arc::new(AtomicBool::new(false)));
        let (cancel, cancelled) = oneshot::channel();
        let stream_cancel = StreamCancel::new();
        conn.running.lock().insert(
            stream,
            Running {
                _cancel: cancel,
                stream_cancel: Arc::clone(&stream_cancel),
            },
        );
        let task = StreamTask {
            server: Arc::clone(self),
            conn: Arc::clone(conn),
            stream,
            sender,
            method,
            total,
            accepted,
            gate,
            credit,
            body,
            granted: granted.clone(),
            cancelled,
            stream_cancel,
        };
        tokio::spawn(task.run());
        Some(Receiving {
            inbound: Inbound::Body {
                total,
                body: Vec::new(),
                reservation: None,
            },
            deliver: Some(deliver),
            granted,
        })
    }

    fn gate(
        &self,
        conn: &Conn,
        sender: u64,
        method: u8,
        total: usize,
    ) -> Result<(Gate, Option<OwnedSemaphorePermit>), String> {
        if !is_known_method(method) {
            return Err("unknown peer RPC method".into());
        }
        if sender == GATEWAY_SENDER_ID && !is_gateway_method(method) {
            return Err("peer RPC method is not allowed for gateways".into());
        }
        if conn.running.lock().len() >= self.streams_per_connection {
            return Err(BUSY.into());
        }
        if !is_raft_method(method) && conn.outbound.is_closed() {
            return Err(BUSY.into());
        }
        if method == BACKFILL {
            if conn.outbound.is_backfill_overloaded() {
                return Err(BUSY.into());
            }
        } else if !is_raft_method(method)
            && !is_control_method(method)
            && (conn.outbound.is_conn_overloaded() || conn.outbound.is_server_overloaded())
        {
            return Err(BUSY.into());
        }
        let try_permit = |semaphore: &Arc<Semaphore>| {
            Arc::clone(semaphore)
                .try_acquire_owned()
                .map_err(|_| BUSY.to_string())
        };
        // Every buffered body holds memory from the budget of its lane until it is dropped, so
        // gateways and data traffic cannot exhaust the memory Raft needs. A primary write
        // reserves its memory later, before its body is sent.
        let budget = if needs_grant(method) {
            None
        } else if method == CARDINALITY_STATUS {
            Some(&self.governance_bytes)
        } else if is_raft_method(method) {
            Some(&self.raft_bytes)
        } else if is_control_method(method) {
            Some(&self.control_bytes)
        } else if method == REPLICATE {
            Some(&self.replica_bytes)
        } else {
            Some(&self.data_bytes)
        };
        let credit = match budget {
            Some(budget) => {
                let bytes = u32::try_from(total).map_err(|_| BUSY.to_string())?;
                let permit = Arc::clone(budget).try_acquire_many_owned(bytes);
                Some(permit.map_err(|_| BUSY.to_string())?)
            }
            None => None,
        };
        let gate = match method {
            PRIMARY_WRITE => Gate::Permit(try_permit(&self.primary)?),
            BACKFILL => Gate::Permit(try_permit(&self.backfills)?),
            REPLICATE => Gate::Permit(try_permit(&self.replicas)?),
            KNOWN_SERIES => Gate::Permit(try_permit(&self.known_series)?),
            CARDINALITY_STATUS => Gate::Permit(try_permit(&self.governance)?),
            READ | READ_BATCH | READ_PARTIAL_RATE | READ_WINDOW_NODE => {
                match Arc::clone(&self.reads).try_acquire_owned() {
                    Ok(permit) => Gate::Permit(permit),
                    // A few reads may wait for a read slot; any more are busy.
                    Err(TryAcquireError::NoPermits) => {
                        Gate::Waiter(try_permit(&self.read_waiters)?)
                    }
                    Err(TryAcquireError::Closed) => return Err(BUSY.into()),
                }
            }
            _ => Gate::None,
        };
        Ok((gate, credit))
    }
}

/// The server side of one admitted stream.
struct StreamTask {
    server: Arc<Server>,
    conn: Arc<Conn>,
    stream: u32,
    sender: u64,
    method: u8,
    total: usize,
    accepted: tokio::time::Instant,
    gate: Gate,
    /// Memory reserved for the buffered body; it moves into the [`PeerBody`].
    credit: Option<OwnedSemaphorePermit>,
    body: oneshot::Receiver<Vec<u8>>,
    granted: Option<Arc<AtomicBool>>,
    cancelled: oneshot::Receiver<()>,
    stream_cancel: Arc<StreamCancel>,
}

fn deadline_outcome(result: Result<Option<Reply>, tokio::time::error::Elapsed>) -> Option<Reply> {
    result.unwrap_or_else(|_| Some(Err("peer RPC deadline exceeded".into())))
}

impl StreamTask {
    async fn run(self) {
        let (conn, stream, method, stream_cancel) = (
            Arc::clone(&self.conn),
            self.stream,
            self.method,
            Arc::clone(&self.stream_cancel),
        );
        let outcome = if method == PRIMARY_WRITE {
            self.primary().await
        } else if method == KNOWN_SERIES {
            self.known_series().await
        } else if method == CARDINALITY_STATUS {
            self.governance().await
        } else if is_control_method(method) {
            self.control().await
        } else {
            self.data().await
        };
        conn.finish(stream, method, &stream_cancel, outcome).await;
    }

    async fn control(self) -> Option<Reply> {
        let Self {
            server,
            sender,
            method,
            accepted,
            credit,
            body,
            stream_cancel,
            ..
        } = self;
        // A full Raft snapshot is one request and may take longer than other control calls.
        let limit = if method == SNAPSHOT {
            DATA_TIMEOUT
        } else {
            TIMEOUT
        };
        let deadline = accepted + limit;
        let work = async move {
            let bytes = body.await.ok()?;
            // RPC 36 runs on a blocking scheduler. Keep its permit with the queued
            // body even if the transport drops the future waiting for its reply.
            if method == NODE_ADMIN {
                let permit = tokio::select! {
                    biased;
                    () = stream_cancel.cancelled() => return None,
                    permit = Arc::clone(&server.control).acquire_owned() => permit.ok()?,
                };
                let admin = AdminCall::new(sender, accepted.into_std(), stream_cancel);
                if admin.expired() {
                    return Some(Err("peer RPC deadline exceeded".into()));
                }
                let body = PeerBody {
                    bytes,
                    _held: [credit, Some(permit)],
                    cancel: None,
                    admin: Some(Box::new(admin)),
                };
                return Some((server.handle)(sender, method, body).await);
            }
            // Raft calls are short and never wait behind control calls that need Raft.
            let _permit = if is_raft_method(method) {
                None
            } else {
                Some(server.control.acquire().await.ok()?)
            };
            let body = PeerBody {
                bytes,
                _held: [credit, None],
                cancel: None,
                // Only the cut coordinator consumes this deadline. A queued
                // ReleaseV2 or AbortV2 must still be able to release its owner.
                admin: (method == BACKUP_SNAPSHOT)
                    .then(|| Box::new(AdminCall::new(sender, accepted.into_std(), stream_cancel))),
            };
            Some((server.handle)(sender, method, body).await)
        };
        deadline_outcome(tokio::time::timeout_at(deadline, work).await)
    }

    /// Runs governance RPC 34 with dedicated admission permits, byte credit, and cooperative
    /// cancellation (`StreamCancel`) so it never contends with `control` heartbeats or routing.
    async fn governance(self) -> Option<Reply> {
        let Self {
            server,
            sender,
            accepted,
            gate,
            credit,
            body,
            stream_cancel,
            ..
        } = self;
        let deadline = accepted + TIMEOUT;
        let cancel_on_timeout = Arc::clone(&stream_cancel);
        let work = async move {
            let bytes = tokio::select! {
                biased;
                () = stream_cancel.cancelled() => return None,
                res = body => res.ok()?,
            };
            if tokio::time::Instant::now() >= deadline || stream_cancel.is_cancelled() {
                return Some(Err("peer RPC deadline exceeded".into()));
            }
            let cancel_for_task = Arc::clone(&stream_cancel);
            // Keep `gate` and `credit` owned by the spawned task until the blocking worker
            // actually exits, while signalling `stream_cancel` on timeout/client-cancel.
            let task = tokio::spawn(async move {
                let _gate = gate;
                if tokio::time::Instant::now() >= deadline || cancel_for_task.is_cancelled() {
                    return Err("peer RPC deadline exceeded".into());
                }
                let body = PeerBody {
                    bytes,
                    _held: [credit, None],
                    cancel: Some(cancel_for_task),
                    admin: None,
                };
                (server.handle)(sender, CARDINALITY_STATUS, body).await
            });
            Some(
                task.await
                    .unwrap_or_else(|_| Err("peer RPC handler failed".into())),
            )
        };
        match tokio::time::timeout_at(deadline, work).await {
            Ok(outcome) => outcome,
            Err(_) => {
                cancel_on_timeout.trigger();
                Some(Err("peer RPC deadline exceeded".into()))
            }
        }
    }

    // Share the data byte budget but use only the two dedicated execution
    // slots. A stalled directory must leave room for replication and reads.
    async fn known_series(self) -> Option<Reply> {
        let Self {
            server,
            sender,
            accepted,
            gate,
            credit,
            body,
            mut cancelled,
            ..
        } = self;
        let deadline = accepted + KNOWN_SERIES_TIMEOUT;
        let work = async move {
            let bytes = body.await.ok()?;
            if tokio::time::Instant::now() >= deadline {
                return Some(Err("peer RPC deadline exceeded".into()));
            }
            // A timeout drops the join handle, leaving the permit with any
            // blocking work already in progress, just as for replication.
            let task = tokio::spawn(async move {
                let _gate = gate;
                // Also count time queued for this task before dispatch.
                if tokio::time::Instant::now() >= deadline
                    || !matches!(
                        cancelled.try_recv(),
                        Err(oneshot::error::TryRecvError::Empty)
                    )
                {
                    return Err("peer RPC deadline exceeded".into());
                }
                let body = PeerBody {
                    bytes,
                    _held: [credit, None],
                    cancel: None,
                    admin: None,
                };
                (server.handle)(sender, KNOWN_SERIES, body).await
            });
            Some(
                task.await
                    .unwrap_or_else(|_| Err("peer RPC handler failed".into())),
            )
        };
        deadline_outcome(tokio::time::timeout_at(deadline, work).await)
    }

    async fn data(self) -> Option<Reply> {
        let Self {
            server,
            sender,
            method,
            accepted,
            gate,
            credit,
            body,
            stream_cancel,
            ..
        } = self;
        let cancellable = is_cancellable_read_method(method);
        let work = async move {
            let bytes = if cancellable {
                tokio::select! {
                    biased;
                    () = stream_cancel.cancelled() => {
                        server.read_cancelled_before_dispatch.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    res = body => res.ok()?,
                }
            } else {
                body.await.ok()?
            };
            // A stream waits for its method permit before a data slot, never the reverse.
            let permit = match gate {
                Gate::Waiter(waiting) => {
                    let permit = if cancellable {
                        tokio::select! {
                            biased;
                            () = stream_cancel.cancelled() => {
                                server.read_cancelled_before_dispatch.fetch_add(1, Ordering::Relaxed);
                                return None;
                            }
                            res = Arc::clone(&server.reads).acquire_owned() => res.ok()?,
                        }
                    } else {
                        Arc::clone(&server.reads).acquire_owned().await.ok()?
                    };
                    drop(waiting);
                    Some(permit)
                }
                Gate::Permit(permit) => Some(permit),
                Gate::None => None,
            };
            // Replication holds its own dedicated `replicas` permit and never
            // competes with scans or backfills for shared `data` slots.
            let slot = if method == REPLICATE {
                None
            } else if cancellable {
                Some(tokio::select! {
                    biased;
                    () = stream_cancel.cancelled() => {
                        server.read_cancelled_before_dispatch.fetch_add(1, Ordering::Relaxed);
                        return None;
                    }
                    res = Arc::clone(&server.data).acquire_owned() => res.ok()?,
                })
            } else {
                Some(Arc::clone(&server.data).acquire_owned().await.ok()?)
            };
            if cancellable && stream_cancel.is_cancelled() {
                server
                    .read_cancelled_before_dispatch
                    .fetch_add(1, Ordering::Relaxed);
                return None;
            }
            let body = PeerBody {
                bytes,
                _held: [credit, None],
                cancel: cancellable.then(|| Arc::clone(&stream_cancel)),
                admin: None,
            };
            let call = (server.handle)(sender, method, body);
            if matches!(
                method,
                REPLICATE
                    | READ
                    | READ_BATCH
                    | READ_PARTIAL_RATE
                    | READ_WINDOW_NODE
                    | BACKFILL
                    | VERIFY_BATCH
            ) {
                // Never `select!` around the dispatched handler: a timeout or
                // cancel must not release `slot`/`permit` while blocking work runs.
                let task = tokio::spawn(async move {
                    let result = call.await;
                    drop((slot, permit));
                    result
                });
                Some(
                    task.await
                        .unwrap_or_else(|_| Err("peer RPC handler failed".into())),
                )
            } else {
                let result = call.await;
                drop((slot, permit));
                Some(result)
            }
        };
        deadline_outcome(tokio::time::timeout_at(accepted + DATA_TIMEOUT, work).await)
    }

    async fn primary(self) -> Option<Reply> {
        let Self {
            server,
            conn,
            stream,
            sender,
            total,
            accepted,
            gate,
            body,
            granted,
            mut cancelled,
            ..
        } = self;
        let admit = async {
            let credit = Arc::clone(&server.primary_bytes)
                .acquire_many_owned(u32::try_from(total).ok()?)
                .await
                .ok()?;
            if let Some(granted) = &granted {
                granted.store(true, Ordering::Release);
            }
            conn.outbound.push_signal(stream, KIND_GRANT);
            let bytes = body.await.ok()?;
            let decoder = Arc::clone(&server.decoders).acquire_owned().await.ok()?;
            Some(PeerBody {
                bytes,
                _held: [Some(credit), Some(decoder)],
                cancel: None,
                admin: None,
            })
        };
        let run = async {
            let body = match tokio::time::timeout_at(accepted + DATA_TIMEOUT, admit).await {
                Ok(Some(body)) => body,
                Ok(None) => return None,
                Err(_) => return Some(Err("primary write was not admitted in time".into())),
            };
            let work = async { Some((server.handle)(sender, PRIMARY_WRITE, body).await) };
            deadline_outcome(tokio::time::timeout_at(accepted + PRIMARY_SERVER_TIMEOUT, work).await)
        };
        // The client gave up or the connection ended: the write must not happen.
        let outcome = tokio::select! {
            _ = &mut cancelled => None,
            outcome = run => outcome,
        };
        drop(gate);
        outcome
    }
}

struct BoundedFrame<'a> {
    frame: &'a mut Vec<u8>,
    limit: usize,
    oversized: bool,
}

impl Write for BoundedFrame<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.frame.len() {
            self.oversized = true;
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "peer request exceeds frame limit",
            ));
        }
        self.frame.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn body_limit(method: u8) -> usize {
    match method {
        KNOWN_SERIES => 4 << 20,
        // Each lists at most every tablet of the cluster.
        ENROLL | BACKFILL | DEPART | COVERAGE => 1 << 20,
        READ_WINDOW_NODE => 128 << 10,
        CARDINALITY_STATUS | NODE_ADMIN | QUOTA_SCHEDULE => 64 << 10,
        BACKUP_SNAPSHOT => BACKUP_SNAPSHOT_MAX_REQUEST_BYTES,
        READ_PARTIAL_RATE => MAX_RATE_RPC_BODY,
        // A Raft snapshot travels whole, so it shares the largest data limit.
        SNAPSHOT | PRIMARY_WRITE | REPLICATE | READ | READ_BATCH => MAX_BODY,
        _ => MAX_RAFT_BODY,
    }
}

pub(crate) fn reply_limit(method: u8) -> usize {
    match method {
        KNOWN_SERIES => 4096,
        READ_PARTIAL_RATE | READ_WINDOW_NODE | CARDINALITY_STATUS | NODE_ADMIN
        | BACKUP_SNAPSHOT | QUOTA_SCHEDULE => MAX_RATE_RPC_BODY,
        _ => MAX_BODY,
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::FileTooLarge,
        "peer request exceeds frame limit",
    )
}

fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "peer RPC timed out")
}

fn rpc_cancelled() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "peer RPC cancelled")
}

fn lost() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "peer connection lost")
}

pub(crate) fn reply<T: Serialize>(response: Result<T, String>) -> io::Result<Vec<u8>> {
    match response {
        Ok(_) => Ok(serde_json::to_vec(&response)?),
        Err(message) => Ok(encode_bounded_error_vec(message)),
    }
}

pub(crate) fn decode_reply<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice::<Result<T, String>>(bytes)?.map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use tokio::time::timeout;

    const TEST_LIMITS: Limits = Limits {
        control: 8,
        data: 8,
        primary_streams: 2,
        primary_bytes: 1 << 20,
        decoders: 2,
        replicas: 2,
        reads: 2,
        read_waiters: 2,
        raft_bytes: 64 << 20,
        control_bytes: 64 << 20,
        replica_bytes: 64 << 20,
        data_bytes: 64 << 20,
        streams_per_connection: 64,
        conn_outbound_bytes: 3 << 20,
        server_outbound_bytes: 6 << 20,
        conn_outbound_messages: 128,
        write_timeout: Duration::from_millis(1500),
        idle: Duration::from_secs(30),
    };

    #[test]
    fn frame_writer_stops_at_its_bound_before_sending() {
        let mut bytes = vec![0];
        let mut sink = BoundedFrame {
            frame: &mut bytes,
            limit: 3,
            oversized: false,
        };
        sink.write_all(&[1, 2]).unwrap();
        assert_eq!(
            sink.write_all(&[3]).unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(sink.oversized);
        assert_eq!(bytes, [0, 1, 2]);
    }

    /// Splits a writer batch into `(stream, kind, payload)` frames.
    fn frames(mut bytes: &[u8]) -> Vec<(u32, u8, Vec<u8>)> {
        let mut out = Vec::new();
        while !bytes.is_empty() {
            let stream = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
            let len = u32::from_be_bytes(bytes[5..9].try_into().unwrap()) as usize;
            out.push((stream, bytes[4], bytes[9..9 + len].to_vec()));
            bytes = &bytes[9 + len..];
        }
        out
    }

    fn message(stream: u32, method: u8, len: usize) -> Out {
        Out::Message {
            stream,
            method: Some(method),
            body: Bytes::from(vec![7; len]),
            grant: needs_grant(method),
            permit: None,
        }
    }

    #[test]
    fn writer_interleaves_large_bodies_with_small_requests() {
        let mut outbox = Outbox::default();
        outbox.push(message(1, REPLICATE, 8 * CHUNK));
        outbox.push(message(3, VERIFY, 10));
        outbox.push(Out::Signal {
            stream: 0,
            kind: KIND_PING,
        });
        let mut batch = Vec::new();
        outbox.fill(&mut batch);
        let first = frames(&batch);
        // Control frames go first and the small request does not wait for the large body.
        assert_eq!((first[0].0, first[0].1), (0, KIND_PING));
        assert_eq!((first[1].0, first[1].1), (1, KIND_REQUEST));
        assert_eq!(
            (first[2].0, first[2].1, first[2].2.len()),
            (3, KIND_REQUEST, REQUEST_PREFIX_LEN + 10)
        );
        assert!(first[3..].iter().all(|f| (f.0, f.1) == (1, KIND_DATA)));
        let mut sent = first[1].2.len() - REQUEST_PREFIX_LEN;
        sent += first[3..].iter().map(|f| f.2.len()).sum::<usize>();
        loop {
            batch.clear();
            outbox.fill(&mut batch);
            if batch.is_empty() {
                break;
            }
            for (stream, kind, payload) in frames(&batch) {
                assert_eq!((stream, kind), (1, KIND_DATA));
                assert!(payload.len() <= CHUNK);
                sent += payload.len();
            }
        }
        assert_eq!(sent, 8 * CHUNK);
    }

    #[test]
    fn writer_parks_primary_bodies_until_granted_and_cancels_unsent_bodies() {
        let mut outbox = Outbox::default();
        outbox.push(message(1, PRIMARY_WRITE, 3 * CHUNK));
        let mut batch = Vec::new();
        outbox.fill(&mut batch);
        let head = frames(&batch);
        assert_eq!(head.len(), 1);
        assert_eq!((head[0].0, head[0].1), (1, KIND_REQUEST));
        assert_eq!(head[0].2, [PRIMARY_WRITE, 0, 3, 0, 0]);
        batch.clear();
        outbox.fill(&mut batch);
        assert!(batch.is_empty(), "the body waits for its grant");
        outbox.push(Out::Granted(1));
        outbox.fill(&mut batch);
        let body = frames(&batch);
        assert!(body.iter().all(|f| (f.0, f.1) == (1, KIND_DATA)));
        assert_eq!(body.iter().map(|f| f.2.len()).sum::<usize>(), 3 * CHUNK);

        // A stream that ends with part of its body unsent tells the server; a stream whose
        // request was never written ends silently.
        outbox.push(message(5, REPLICATE, 8 * CHUNK));
        batch.clear();
        outbox.fill(&mut batch);
        outbox.push(message(7, VERIFY, 10));
        for stream in [5, 7] {
            outbox.push(Out::Abandon {
                stream,
                always: false,
            });
        }
        batch.clear();
        outbox.fill(&mut batch);
        let ended: Vec<_> = frames(&batch).iter().map(|f| (f.0, f.1)).collect();
        assert_eq!(ended, [(5, KIND_CANCEL)]);
    }

    fn pair(addr: SocketAddr) -> (PeerRpc, PeerRpc) {
        let client = PeerRpc::for_test(1, Arc::new(BTreeMap::from([(1, addr), (2, addr)])));
        let server = client.with_id(2);
        (client, server)
    }

    #[tokio::test]
    async fn control_writer_yields_without_extending_the_batch_or_losing_cancels() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, server) = pair(listener.local_addr().unwrap());
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut tls = server.tls.acceptor().accept(socket).await.unwrap();
            pick_version(&mut tls, peer_protocol())
                .await
                .unwrap()
                .unwrap();
            let mut expected = raw_request(APPEND, &[7])[HELLO_LEN..].to_vec();
            put_frame(&mut expected, 0, KIND_PING, &[], &[]);
            let mut received = vec![0; expected.len()];
            tls.read_exact(&mut received).await.unwrap();
            assert_eq!(received, expected);
        });
        let tls = connect_peer(
            &client.addr(2).unwrap(),
            2,
            client.tls.client(),
            client.allowlist(),
        )
        .await
        .unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(message(1, APPEND, 1)).unwrap();
        let expired = Bytes::copy_from_slice(b"expired");
        tx.send(Out::Message {
            stream: 2,
            method: Some(STATUS),
            body: expired.clone(),
            grant: false,
            permit: None,
        })
        .unwrap();
        tx.send(Out::Abandon {
            stream: 2,
            always: true,
        })
        .unwrap();

        // Force a yield at the first receive without assuming Tokio's budget size.
        let mut writer = std::pin::pin!(write_frames(tls, rx));
        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(futures_util::poll!(&mut writer).is_pending());
        assert!(
            !expired.is_unique(),
            "drained through the cancel without yielding"
        );
        // A signal would overtake APPEND if the writer resumed with an open-ended drain.
        tx.send(Out::Signal {
            stream: 0,
            kind: KIND_PING,
        })
        .unwrap();
        drop(tx);
        timeout(TIMEOUT, writer).await.unwrap().unwrap();
        timeout(TIMEOUT, peer).await.unwrap().unwrap();
    }

    async fn serve_test<F, Fut>(limits: Limits, handle: F) -> (PeerRpc, tokio::task::JoinHandle<()>)
    where
        F: Fn(u64, u8, PeerBody) -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>, String>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, server) = pair(listener.local_addr().unwrap());
        (
            client,
            tokio::spawn(server.serve_with(listener, handle, limits)),
        )
    }

    fn echo(method: u8, len: usize) -> Result<Vec<u8>, String> {
        reply(Ok((method, len))).map_err(|e| e.to_string())
    }

    #[tokio::test]
    async fn read_reply_exhaustion_drains_only_that_stream() {
        let (client, server) = serve_test(LIMITS, |_, method, body| async move {
            if method == READ && body.len() > 8 {
                return Ok(vec![1; CHUNK * 2]);
            }
            echo(method, body.len())
        })
        .await;
        tokio::task::spawn_blocking(move || {
            let pool = QueryMemory::new(128);
            let err = client
                .call_query(2, READ, &"large result", &pool)
                .unwrap_err();
            assert_eq!(err.to_string(), QUERY_BUSY);
            assert_eq!(pool.used(), 0);
            let small = client.call_query(2, READ, &(), &pool).unwrap();
            assert_eq!(decode_reply::<(u8, usize)>(&small).unwrap().0, READ);
            assert_eq!(pool.used(), small.len());
            drop(small);
            assert_eq!(pool.used(), 0);
            assert_eq!(client.mux.opened.load(Ordering::Relaxed), 1);
        })
        .await
        .unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn data_preflight_uses_the_replication_lane_and_rejects_a_lost_link() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, server) = pair(addr);
        drop(listener);
        tokio::task::spawn_blocking({
            let client = client.clone();
            move || assert!(client.warm_data(2, TIMEOUT).is_err())
        })
        .await
        .unwrap();
        let serve = tokio::spawn(server.serve(
            TcpListener::bind(addr).await.unwrap(),
            |_, method, body| async move {
                assert_eq!(method, REPLICATE);
                assert_eq!(&*body, b"[]");
                reply(Ok(Vec::<u8>::new())).map_err(|e| e.to_string())
            },
        ));
        tokio::task::spawn_blocking(move || {
            let first = client.warm_data(2, TIMEOUT).unwrap();
            let _: Vec<u8> = client.call_raw(2, REPLICATE, b"[]").unwrap();
            assert_eq!(client.warm_data(2, TIMEOUT).unwrap(), first);
            assert_eq!(client.links_opened(), 2);
            client.link(2, Lane::Data).unwrap().shared.fail(&lost());
            let next = client.warm_data(2, TIMEOUT).unwrap();
            assert_eq!(next.0, first.0);
            assert_ne!(next.1, first.1);
        })
        .await
        .unwrap();
        serve.abort();
    }

    #[tokio::test]
    async fn concurrent_calls_share_one_connection_per_lane() {
        let (client, server) = serve_test(LIMITS, |_, method, body| async move {
            if method == READ {
                // A reply of several frames.
                return reply(Ok(vec![9u8; 3 * CHUNK + 17])).map_err(|e| e.to_string());
            }
            echo(method, body.len())
        })
        .await;
        let big = vec![0x42u8; 5 * CHUNK + 3];
        let mut calls = tokio::task::JoinSet::new();
        for i in 0..48usize {
            let (client, big) = (client.clone(), big.clone());
            calls.spawn_blocking(move || match i % 4 {
                0 => {
                    let reply: (u8, usize) = client.call_raw(2, REPLICATE, &big).unwrap();
                    assert_eq!(reply, (REPLICATE, big.len()));
                }
                1 => {
                    let reply: Vec<u8> = client.call(2, READ, &i).unwrap();
                    assert_eq!(reply.len(), 3 * CHUNK + 17);
                }
                2 => {
                    let reply: (u8, usize) = client.call(2, HEARTBEAT, &i).unwrap();
                    assert_eq!(reply.0, HEARTBEAT);
                }
                _ => {
                    let reply: (u8, usize) =
                        client.call_with_timeout(2, STATUS, &(), TIMEOUT).unwrap();
                    assert_eq!(reply.0, STATUS);
                }
            });
        }
        for _ in 0..16 {
            let client = client.clone();
            calls.spawn(async move {
                let reply: (u8, usize) = client.call_async(2, VOTE, &(), TIMEOUT).await.unwrap();
                assert_eq!(reply.0, VOTE);
            });
        }
        while let Some(joined) = calls.join_next().await {
            joined.unwrap();
        }
        assert_eq!(
            client.links_opened(),
            2,
            "one control and one data connection"
        );
        server.abort();
    }

    #[tokio::test]
    async fn full_primary_lane_answers_busy_while_other_methods_proceed() {
        let (entered, mut admitted) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let gate = release.clone();
        let (client, server) = serve_test(TEST_LIMITS, move |_, method, body| {
            let (entered, gate) = (entered.clone(), gate.clone());
            async move {
                if method == PRIMARY_WRITE {
                    entered.send(()).unwrap();
                    gate.acquire().await.unwrap().forget();
                }
                echo(method, body.len())
            }
        })
        .await;
        let mut writes = Vec::new();
        for _ in 0..TEST_LIMITS.primary_streams {
            let client = client.clone();
            writes.push(tokio::spawn(async move {
                client
                    .call_async::<_, (u8, usize)>(2, PRIMARY_WRITE, &"w", PRIMARY_CLIENT_TIMEOUT)
                    .await
            }));
            assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(()));
        }
        let busy = client
            .call_async::<_, (u8, usize)>(2, PRIMARY_WRITE, &"w", TIMEOUT)
            .await
            .unwrap_err();
        assert!(busy.to_string().contains("busy"), "{busy}");
        for method in [READ, REPLICATE, HEARTBEAT, VOTE] {
            let reply: (u8, usize) = client.call_async(2, method, &(), TIMEOUT).await.unwrap();
            assert_eq!(reply.0, method);
        }
        release.add_permits(TEST_LIMITS.primary_streams);
        for write in writes {
            assert_eq!(write.await.unwrap().unwrap().0, PRIMARY_WRITE);
        }
        assert_eq!(client.links_opened(), 2);
        server.abort();
    }

    #[tokio::test]
    async fn timed_out_membership_checks_keep_their_own_slots_until_the_handler_exits() {
        let (started, mut entered) = mpsc::unbounded_channel();
        let handler: Handler = Arc::new(move |_, method, _body| {
            let started = started.clone();
            Box::pin(async move {
                if method == KNOWN_SERIES {
                    tokio::task::spawn_blocking(move || {
                        let (release, wait) = oneshot::channel::<()>();
                        started.send(release).unwrap();
                        let _ = wait.blocking_recv();
                    })
                    .await
                    .unwrap();
                }
                Ok(reply(Ok(method)).unwrap().into())
            })
        });
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                data: 2,
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        let send = |stream, method| {
            let incoming = server
                .admit(&conn, stream, 1, method, 1, tokio::time::Instant::now())
                .unwrap();
            if let Some(deliver) = incoming.deliver {
                deliver.send(vec![0]).unwrap();
            }
        };
        async fn next(conn: &Conn) -> io::Result<u8> {
            let Some((_, body)) = timeout(TIMEOUT, conn.outbound.recv_test_reply())
                .await
                .unwrap()
            else {
                panic!("expected a peer reply");
            };
            decode_reply(&body)
        }

        send(1, KNOWN_SERIES);
        send(2, KNOWN_SERIES);
        let first = timeout(TIMEOUT, entered.recv()).await.unwrap().unwrap();
        let second = timeout(TIMEOUT, entered.recv()).await.unwrap().unwrap();
        for _ in 0..2 {
            let error = next(&conn).await.unwrap_err();
            assert!(error.to_string().contains("deadline"), "{error}");
        }
        // Both handlers are still blocked after the server answered. A third
        // probe gets no queue entry, and both regular data slots remain free.
        send(3, KNOWN_SERIES);
        assert_eq!(next(&conn).await.unwrap_err().to_string(), BUSY);
        assert_eq!(server.data.available_permits(), 2);
        for (stream, method) in [(4, REPLICATE), (5, READ)] {
            send(stream, method);
            assert_eq!(next(&conn).await.unwrap(), method);
        }
        first.send(()).unwrap();
        second.send(()).unwrap();
        drop(
            timeout(TIMEOUT, server.known_series.acquire_many(2))
                .await
                .unwrap()
                .unwrap(),
        );
        send(6, KNOWN_SERIES);
        timeout(TIMEOUT, entered.recv())
            .await
            .unwrap()
            .unwrap()
            .send(())
            .unwrap();
        assert_eq!(next(&conn).await.unwrap(), KNOWN_SERIES);
    }

    #[tokio::test]
    async fn expired_or_cancelled_membership_is_discarded_before_dispatch() {
        let calls = Arc::new(AtomicU32::new(0));
        let observed = calls.clone();
        let handler: Handler = Arc::new(move |_, _, _| {
            observed.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(Bytes::from_static(b"unexpected")) })
        });
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            TEST_LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        // Queue both complete bodies before the single-thread runtime can
        // poll either stream. One expired in the queue and one was cancelled.
        let now = tokio::time::Instant::now();
        for (stream, accepted) in [(1, now - KNOWN_SERIES_TIMEOUT), (2, now)] {
            let incoming = server
                .admit(&conn, stream, 1, KNOWN_SERIES, 1, accepted)
                .unwrap();
            incoming.deliver.unwrap().send(vec![0]).unwrap();
        }
        conn.running.lock().remove(&2);
        let Some((1, body)) = timeout(TIMEOUT, conn.outbound.recv_test_reply())
            .await
            .unwrap()
        else {
            panic!("expected an expired membership reply");
        };
        assert!(decode_reply::<u8>(&body)
            .unwrap_err()
            .to_string()
            .contains("deadline"));
        drop(
            timeout(TIMEOUT, server.known_series.acquire_many(2))
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(conn.outbound.try_recv_test_reply().is_none());
    }

    #[tokio::test]
    async fn rpc36_skips_abandoned_admission_and_keeps_the_permit_with_queued_work() {
        let (queued, mut jobs) = mpsc::unbounded_channel();
        let handler: Handler = Arc::new(move |_, _, body| {
            queued.send(body).unwrap();
            Box::pin(std::future::pending())
        });
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            TEST_LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        let now = tokio::time::Instant::now();
        for (stream, accepted) in [(1, now - TIMEOUT), (2, now), (3, now)] {
            let incoming = server
                .admit(&conn, stream, 2, NODE_ADMIN, 1, accepted)
                .unwrap();
            incoming.deliver.unwrap().send(vec![stream as u8]).unwrap();
        }
        // No task has polled on this single-thread runtime yet.
        conn.running.lock().remove(&2);
        let Some((1, body)) = timeout(TIMEOUT, conn.outbound.recv_test_reply())
            .await
            .unwrap()
        else {
            panic!("expected the expired admin request to fail");
        };
        assert!(decode_reply::<u8>(&body)
            .unwrap_err()
            .to_string()
            .contains("deadline"));
        let job = timeout(TIMEOUT, jobs.recv()).await.unwrap().unwrap();
        assert_eq!(&*job, &[3]);
        conn.running.lock().remove(&3);
        assert!(job.admin.as_ref().unwrap().expired());
        assert_eq!(server.control.available_permits(), TEST_LIMITS.control - 1);
        drop(job);
        assert_eq!(server.control.available_permits(), TEST_LIMITS.control);
        assert!(jobs.try_recv().is_err());
    }

    #[tokio::test]
    async fn reads_beyond_the_waiters_are_busy_while_heartbeats_progress() {
        let (entered, mut admitted) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let gate = release.clone();
        let (client, server) = serve_test(TEST_LIMITS, move |_, method, body| {
            let (entered, gate) = (entered.clone(), gate.clone());
            async move {
                if method == READ {
                    entered.send(()).unwrap();
                    gate.acquire().await.unwrap().forget();
                }
                echo(method, body.len())
            }
        })
        .await;
        let read = |client: &PeerRpc| {
            let client = client.clone();
            tokio::spawn(async move {
                client
                    .call_async::<_, (u8, usize)>(2, READ, &(), DATA_TIMEOUT)
                    .await
            })
        };
        let mut reads = Vec::new();
        for _ in 0..TEST_LIMITS.reads {
            reads.push(read(&client));
            assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(()));
        }
        let waiting: Vec<_> = (0..TEST_LIMITS.read_waiters)
            .map(|_| read(&client))
            .collect();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(admitted.try_recv().is_err(), "waiting reads must not run");
        assert!(waiting.iter().all(|read| !read.is_finished()));
        let busy = client
            .call_async::<_, (u8, usize)>(2, READ, &(), TIMEOUT)
            .await
            .unwrap_err();
        assert!(busy.to_string().contains("busy"), "{busy}");
        let reply: (u8, usize) = client.call_async(2, HEARTBEAT, &(), TIMEOUT).await.unwrap();
        assert_eq!(reply.0, HEARTBEAT);

        release.add_permits(TEST_LIMITS.reads);
        for _ in 0..TEST_LIMITS.read_waiters {
            assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(()));
        }
        release.add_permits(TEST_LIMITS.read_waiters);
        for read in reads.into_iter().chain(waiting) {
            assert_eq!(read.await.unwrap().unwrap().0, READ);
        }
        server.abort();
    }

    #[tokio::test]
    async fn primary_bodies_wait_for_memory_without_blocking_their_connection() {
        let (entered, mut admitted) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let gate = release.clone();
        let (client, server) = serve_test(TEST_LIMITS, move |_, method, body| {
            let (entered, gate) = (entered.clone(), gate.clone());
            async move {
                if method == PRIMARY_WRITE {
                    entered.send(body.len()).unwrap();
                    gate.acquire().await.unwrap().forget();
                }
                echo(method, body.len())
            }
        })
        .await;
        // Two bodies fit in the 1 MiB budget only one at a time.
        let len = 700 << 10;
        let write = |client: &PeerRpc| {
            let client = client.clone();
            tokio::task::spawn_blocking(move || {
                client.call_raw::<(u8, usize)>(2, PRIMARY_WRITE, &vec![1; len])
            })
        };
        let first = write(&client);
        assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(len));
        let second = write(&client);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            admitted.try_recv().is_err(),
            "the second body waits for memory"
        );
        let reply: (u8, usize) = client.call_async(2, READ, &(), TIMEOUT).await.unwrap();
        assert_eq!(reply.0, READ);

        release.add_permits(1);
        assert_eq!(first.await.unwrap().unwrap(), (PRIMARY_WRITE, len));
        assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(len));
        release.add_permits(1);
        assert_eq!(second.await.unwrap().unwrap(), (PRIMARY_WRITE, len));
        assert_eq!(client.links_opened(), 1);
        server.abort();
    }

    #[tokio::test]
    async fn a_cancelled_primary_write_aborts_its_handler() {
        struct Dropped(Option<oneshot::Sender<()>>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }
        let (dropped, aborted) = oneshot::channel();
        let slot = Arc::new(Mutex::new(Some(dropped)));
        let (client, server) = serve_test(TEST_LIMITS, move |_, method, body| {
            let guard = Dropped(if method == PRIMARY_WRITE {
                slot.lock().take()
            } else {
                None
            });
            async move {
                if guard.0.is_some() {
                    let _guard = guard;
                    std::future::pending::<()>().await;
                }
                echo(method, body.len())
            }
        })
        .await;
        let err = client
            .call_async::<_, (u8, usize)>(2, PRIMARY_WRITE, &"w", Duration::from_millis(300))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
        timeout(TIMEOUT, aborted).await.unwrap().unwrap();
        // The connection outlives the cancelled stream.
        let reply: (u8, usize) = client.call_async(2, VERIFY, &(), TIMEOUT).await.unwrap();
        assert_eq!(reply.0, VERIFY);
        assert_eq!(client.links_opened(), 1);
        server.abort();
    }

    #[tokio::test]
    async fn a_silent_peer_fails_its_streams_after_the_keepalive_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, _) = pair(listener.local_addr().unwrap());
        let client = client.with_keepalive(Duration::from_millis(50), Duration::from_millis(400));
        let acceptor = peer_tls::test_tls(PeerIdentity::Node(2)).acceptor();
        let silent = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(socket).await.unwrap();
            pick_version(&mut tls, peer_protocol())
                .await
                .unwrap()
                .unwrap();
            let _ = tls.read_to_end(&mut Vec::new()).await;
        });
        let started = Instant::now();
        let err = client
            .call_async::<_, u64>(2, STATUS, &(), Duration::from_secs(10))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
        assert!(err.to_string().contains("stopped answering"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(3));
        silent.abort();
    }

    #[tokio::test]
    async fn a_lost_connection_is_replaced_on_the_next_call() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, server) = pair(addr);
        let handle = |peer: u64, _: u8, _: PeerBody| async move {
            reply(Ok(peer)).map_err(|e| e.to_string())
        };
        let first = tokio::spawn(server.clone().serve(listener, handle));
        assert_eq!(
            client
                .call_async::<_, u64>(2, STATUS, &(), TIMEOUT)
                .await
                .unwrap(),
            1
        );
        first.abort();
        let _ = first.await;
        let second = tokio::spawn(server.serve(TcpListener::bind(addr).await.unwrap(), handle));
        // The dead connection fails, and an idempotent call moves to a new one.
        assert_eq!(
            client
                .call_async::<_, u64>(2, STATUS, &(), TIMEOUT)
                .await
                .unwrap(),
            1
        );
        assert_eq!(client.links_opened(), 2);
        second.abort();
    }

    #[tokio::test]
    async fn oversized_frames_fail_before_they_are_sent() {
        let (client, server) = serve_test(LIMITS, |_, _, _| async move {
            Ok(vec![b'x'; MAX_RATE_RPC_BODY + 1])
        })
        .await;
        let err = client
            .encode_raw(VOTE, &vec![0; MAX_RAFT_BODY + 1])
            .err()
            .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::FileTooLarge);
        let err = client
            .encode_json(DEPART, &vec![0u8; 1 << 20])
            .err()
            .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::FileTooLarge);
        let err = client
            .call_async::<_, ()>(2, READ_PARTIAL_RATE, &(), TIMEOUT)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("exceeds frame limit"), "{err}");
        server.abort();
    }

    #[tokio::test]
    async fn lane_budgets_answer_busy_while_raft_proceeds() {
        let limits = Limits {
            control_bytes: 1024,
            replica_bytes: 1 << 20,
            data_bytes: 1 << 20,
            ..TEST_LIMITS
        };
        let (client, server) =
            serve_test(
                limits,
                |_, method, body| async move { echo(method, body.len()) },
            )
            .await;
        let big = vec![b'7'; 2 << 20];
        let err = client
            .call_frame_async::<(u8, usize)>(
                2,
                client.encode_raw(REPLICATE, &big).unwrap(),
                TIMEOUT,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("busy"), "{err}");
        let large = "x".repeat(2048);
        let err = client
            .call_async::<_, (u8, usize)>(2, HEARTBEAT, &large, TIMEOUT)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("busy"), "{err}");
        let reply: (u8, usize) = client.call_async(2, APPEND, &large, TIMEOUT).await.unwrap();
        assert_eq!(reply, (APPEND, large.len() + 2));
        // Rejected bodies are read and dropped; the connection serves later calls.
        let small = client.encode_raw(REPLICATE, &big[..1000]).unwrap();
        let reply: (u8, usize) = client.call_frame_async(2, small, TIMEOUT).await.unwrap();
        assert_eq!(reply, (REPLICATE, 1000));
        assert_eq!(client.links_opened(), 2);
        server.abort();
    }

    #[tokio::test]
    async fn a_stalled_frame_closes_its_connection() {
        let limits = Limits {
            idle: Duration::from_millis(300),
            ..TEST_LIMITS
        };
        let (client, server) =
            serve_test(
                limits,
                |_, method, body| async move { echo(method, body.len()) },
            )
            .await;
        let socket = client.addr(2).unwrap().connect().await.unwrap();
        let mut tls = tokio_rustls::TlsConnector::from(client.tls.client())
            .connect(PeerIdentity::Node(2).server_name().unwrap(), socket)
            .await
            .unwrap();
        // A request whose first frame announces ten body bytes and sends four.
        let mut bytes = raw_request(STATUS, b"null");
        let frame_len = HELLO_LEN + 5;
        bytes[frame_len..frame_len + 4].copy_from_slice(&15u32.to_be_bytes());
        let body_len = HELLO_LEN + FRAME_HEADER_LEN + 1;
        bytes[body_len..body_len + 4].copy_from_slice(&10u32.to_be_bytes());
        tls.write_all(&bytes).await.unwrap();
        tls.flush().await.unwrap();
        let started = Instant::now();
        let read = timeout(Duration::from_secs(5), tls.read_to_end(&mut Vec::new())).await;
        assert!(read.is_ok(), "the server must close a stalled connection");
        assert!(started.elapsed() >= Duration::from_millis(250));
        server.abort();
    }

    #[tokio::test]
    async fn gateway_sender_allowed_only_for_client_and_status_methods() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr)]));
        let server = PeerRpc::for_test(2, Arc::clone(&peers));
        let gateway = PeerRpc::for_test(GATEWAY_SENDER_ID, Arc::clone(&peers));
        let server_task = tokio::spawn(server.serve(listener, |_, method, _| async move {
            reply(Ok(method)).map_err(|e| e.to_string())
        }));

        for allowed in [
            ROUTING,
            ENSURE_ROUTE,
            PRIMARY_WRITE,
            READ,
            READ_BATCH,
            READ_PARTIAL_RATE,
            READ_WINDOW_NODE,
            VERIFY,
            VERIFY_BATCH,
            METADATA_WRITE,
            METADATA_READ,
            EXEMPLAR_READ,
            STATUS,
            CARDINALITY_STATUS,
            NODE_ADMIN,
        ] {
            let resp: u8 = gateway
                .call_async(2, allowed, &(), TIMEOUT)
                .await
                .expect("gateway method should succeed");
            assert_eq!(resp, allowed);
        }

        for forbidden in [
            VOTE,
            APPEND,
            SNAPSHOT,
            HEARTBEAT,
            REPLICATE,
            KNOWN_SERIES,
            TRANSFER_LEADER,
            PRE_VOTE,
            ENROLL,
            BACKFILL,
            DEPART,
            COVERAGE,
            PRESENCE,
            QUOTA_SCHEDULE,
        ] {
            let err = gateway
                .call_async::<_, u8>(2, forbidden, &(), TIMEOUT)
                .await
                .expect_err("gateway must not invoke Raft/replication methods");
            assert!(err.to_string().contains("not allowed"), "{err}");
        }
        server_task.abort();
    }

    #[test]
    fn q5_phase2_rpc39_read_batch_method_registration_and_protocol_unchanged() {
        assert_eq!(READ_BATCH, 39);
        assert!(is_known_method(READ_BATCH));
        assert!(!is_control_method(READ_BATCH));
        assert!(!is_raft_method(READ_BATCH));
        assert!(is_gateway_method(READ_BATCH));
        assert!(is_retryable(READ_BATCH));
        assert!(is_cancellable_read_method(READ_BATCH));
        assert_eq!(body_limit(READ_BATCH), MAX_BODY);
        assert_eq!(reply_limit(READ_BATCH), MAX_BODY);
        // Mixed-version rolling upgrade compatibility: PEER_PROTOCOL.min must stay 1.
        assert_eq!(peer_protocol().min, 1);
        assert_eq!(peer_protocol().max, 1);
    }

    #[test]
    fn w8_s11_rpc38_is_registered_storage_only_control_method() {
        assert!(
            is_known_method(38),
            "RPC 38 (QUOTA_SCHEDULE) must be registered as a known peer RPC method"
        );
        assert!(
            is_control_method(38),
            "RPC 38 must route on the control lane"
        );
        assert!(
            !is_gateway_method(38),
            "RPC 38 must be strictly storage-node-only (forbidden for gateways)"
        );
        assert_eq!(body_limit(38), 64 << 10);
        assert_eq!(reply_limit(38), MAX_RATE_RPC_BODY);
    }

    /// The version offer and one request on stream 1, as a client sends them.
    fn raw_request(method: u8, body: &[u8]) -> Vec<u8> {
        let mut bytes = PREFACE.to_vec();
        bytes.extend_from_slice(&peer_protocol().min.to_be_bytes());
        bytes.extend_from_slice(&peer_protocol().max.to_be_bytes());
        let total = (body.len() as u32).to_be_bytes();
        let prefix = [method, total[0], total[1], total[2], total[3]];
        put_frame(&mut bytes, 1, KIND_REQUEST, &prefix, body);
        bytes
    }

    /// Sends STATUS to node 2 with a hand-built client configuration.
    async fn status_with(config: rustls::ClientConfig, addr: SocketAddr) -> io::Result<u64> {
        let socket = TcpStream::connect(addr).await?;
        let mut tls = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(PeerIdentity::Node(2).server_name()?, socket)
            .await?;
        tls.write_all(&raw_request(STATUS, b"null")).await?;
        tls.flush().await?;
        let mut answer = [0u8; ANSWER_LEN];
        tls.read_exact(&mut answer).await?;
        assert_eq!(answer[..2], peer_protocol().max.to_be_bytes());
        let (stream, kind, len) = read_header(&mut tls).await?;
        assert_eq!((stream, kind), (1, KIND_REPLY));
        let total = tls.read_u32().await? as usize;
        assert_eq!(total + REPLY_PREFIX_LEN, len);
        let mut body = vec![0; total];
        tls.read_exact(&mut body).await?;
        decode_reply(&body)
    }

    #[tokio::test]
    async fn requests_are_bound_to_certificate_identities() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let server = PeerRpc::for_test(2, Arc::clone(&peers));
        let server_task = tokio::spawn(server.serve(listener, |peer, _, _| async move {
            reply(Ok(peer)).map_err(|e| e.to_string())
        }));

        // The handler sees the identity proven by the client certificate.
        for id in [1, 3, GATEWAY_SENDER_ID] {
            let rpc = PeerRpc::for_test(id, Arc::clone(&peers));
            let peer: u64 = rpc.call_async(2, STATUS, &(), TIMEOUT).await.unwrap();
            assert_eq!(peer, id);
            let blocking = tokio::task::spawn_blocking(move || rpc.call::<_, u64>(2, STATUS, &()));
            assert_eq!(blocking.await.unwrap().unwrap(), id);
        }

        // A client checks the server certificate: node 2 cannot answer as node 3.
        let client = PeerRpc::for_test(1, Arc::clone(&peers));
        let err = client
            .call_async::<_, u64>(3, STATUS, &(), TIMEOUT)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");

        // Certificates from another cluster CA are refused.
        let other = tempfile::tempdir().unwrap();
        peer_tls::create_peer_certificates(other.path()).unwrap();
        let foreign_dir = other.path().join("node-1");
        let foreign = PeerTls::load(&foreign_dir, PeerIdentity::Node(1), &[1, 2, 3]).unwrap();
        let addresses = peers.iter().map(|(&id, &addr)| (id, addr.into())).collect();
        let foreign = PeerRpc::new(1, Arc::new(addresses), foreign);
        assert!(foreign
            .call_async::<_, u64>(2, STATUS, &(), TIMEOUT)
            .await
            .is_err());

        // The server itself refuses clients without a certificate of its CA.
        let provider = peer_tls::crypto_provider();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(peer_tls::test_ca()).unwrap();
        let trusting = || {
            rustls::ClientConfig::builder_with_provider(provider.clone())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_root_certificates(roots.clone())
        };
        let anonymous = trusting().with_no_client_auth();
        assert!(status_with(anonymous, addr).await.is_err());
        use rustls::pki_types::{pem::PemObject as _, CertificateDer, PrivateKeyDer};
        let foreign_cert = CertificateDer::from_pem_file(foreign_dir.join("cert.pem")).unwrap();
        let foreign_key = PrivateKeyDer::from_pem_file(foreign_dir.join("key.pem")).unwrap();
        let impostor = trusting()
            .with_client_auth_cert(vec![foreign_cert], foreign_key)
            .unwrap();
        assert!(status_with(impostor, addr).await.is_err());

        // A cleartext frame never reaches the handler.
        let mut plain = TcpStream::connect(addr).await.unwrap();
        plain
            .write_all(&raw_request(STATUS, b"null"))
            .await
            .unwrap();
        let mut reply = Vec::new();
        let _ = timeout(TIMEOUT, plain.read_to_end(&mut reply))
            .await
            .unwrap();
        let at = FRAME_HEADER_LEN + REPLY_PREFIX_LEN;
        let answered = reply.len() > at && decode_reply::<u64>(&reply[at..]).is_ok();
        assert!(!answered, "{reply:?}");
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_revoked_certificate_loses_its_connections_and_cannot_reconnect() {
        let temp = tempfile::tempdir().unwrap();
        let out = temp.path().join("tls");
        peer_tls::create_peer_certificates(&out).unwrap();
        let load =
            |dir: &str, identity| PeerTls::load(&out.join(dir), identity, &[1, 2, 3]).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers: BTreeMap<u64, PeerAddr> = [1, 2, 3].map(|id| (id, addr.into())).into();
        let peers = Arc::new(peers);
        let rpc = |id: u64, dir: &str, identity| {
            PeerRpc::new(id, Arc::clone(&peers), load(dir, identity))
        };
        let server = rpc(2, "node-2", PeerIdentity::Node(2));
        let server_tls = Arc::clone(&server.tls);
        let server_task = tokio::spawn(server.serve(listener, |peer, _, _| async move {
            reply(Ok(peer)).map_err(|e| e.to_string())
        }));
        let first = rpc(1, "node-1", PeerIdentity::Node(1));
        let third = rpc(3, "node-3", PeerIdentity::Node(3));
        let gateway = rpc(GATEWAY_SENDER_ID, "gateway", PeerIdentity::Gateway);
        for client in [&first, &third, &gateway] {
            let peer: u64 = client.call_async(2, STATUS, &(), TIMEOUT).await.unwrap();
            assert_eq!(peer, client.id);
        }
        let opened = [first.links_opened(), gateway.links_opened()];

        // The CA revokes node 3. The server rereads its list: the established connection with
        // node 3 closes and node 3 cannot connect again, while the others keep theirs.
        peer_tls::revoke_peer_certificate(&out, "node-3").unwrap();
        server_tls.reload();
        let refused = timeout(TIMEOUT, async {
            loop {
                match third.call_async::<_, u64>(2, STATUS, &(), TIMEOUT).await {
                    Err(error) => break error,
                    Ok(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .unwrap();
        assert!(refused.to_string().contains("peer connection"), "{refused}");
        for _ in 0..3 {
            assert!(third
                .call_async::<_, u64>(2, STATUS, &(), TIMEOUT)
                .await
                .is_err());
        }
        for client in [&first, &gateway] {
            let peer: u64 = client.call_async(2, STATUS, &(), TIMEOUT).await.unwrap();
            assert_eq!(peer, client.id);
        }
        assert_eq!([first.links_opened(), gateway.links_opened()], opened);

        // A client rereading the list also drops its own connection to a revoked server, and
        // refuses it again: node 1 no longer trusts a server presenting node 2's certificate.
        peer_tls::revoke_peer_certificate(&out, "node-2").unwrap();
        first.tls.reload();
        let refused = timeout(TIMEOUT, async {
            loop {
                match first.call_async::<_, u64>(2, STATUS, &(), TIMEOUT).await {
                    Err(error) => break error,
                    Ok(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .unwrap();
        assert!(refused.to_string().contains("peer connection"), "{refused}");
        assert!(first
            .call_async::<_, u64>(2, STATUS, &(), TIMEOUT)
            .await
            .is_err());
        let peer: u64 = gateway.call_async(2, STATUS, &(), TIMEOUT).await.unwrap();
        assert_eq!(peer, GATEWAY_SENDER_ID);
        server_task.abort();
    }

    #[tokio::test]
    async fn each_connection_negotiates_the_newest_shared_version() {
        let range = |min, max| VersionRange { min, max };
        let negotiate = |client: VersionRange, server: VersionRange| async move {
            let (mut near, mut far) = tokio::io::duplex(64);
            let serve = tokio::spawn(async move { pick_version(&mut far, server).await });
            let offered = offer_versions(&mut near, 2, client).await;
            (offered, serve.await.unwrap().unwrap())
        };
        // A build of the next release talks to one of the previous release either way.
        let (client, server) = negotiate(range(1, 2), range(1, 1)).await;
        assert_eq!((client.unwrap(), server), (1, Ok(1)));
        let (client, server) = negotiate(range(1, 1), range(1, 2)).await;
        assert_eq!((client.unwrap(), server), (1, Ok(1)));
        let (client, server) = negotiate(range(2, 3), range(1, 3)).await;
        assert_eq!((client.unwrap(), server), (3, Ok(3)));
        // Without a shared version both sides refuse and say why.
        let (client, server) = negotiate(range(3, 4), range(1, 2)).await;
        let error = client.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains("speaks peer protocol 1..=2"),
            "{error}"
        );
        let refusal = server.unwrap_err();
        assert_eq!(
            refusal.to_string(),
            "it speaks peer protocol 3..=4, and this build speaks 1..=2; upgrade the older process"
        );

        // A build that predates negotiation sends its old preface first: no answer.
        let (mut near, mut far) = tokio::io::duplex(64);
        near.write_all(b"HWPEER05\0\0\0\x01").await.unwrap();
        let refusal = pick_version(&mut far, peer_protocol())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(refusal, Refusal::Preface(*b"HWPEER05"));
        assert!(
            refusal
                .to_string()
                .starts_with("it began with \"HWPEER05\""),
            "{refusal}"
        );
        drop(far);
        let mut rest = Vec::new();
        near.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty());
        // Such a server reads eight bytes and hangs up; the client names the likely cause.
        let (mut near, mut far) = tokio::io::duplex(64);
        let old_server = tokio::spawn(async move {
            let mut preface = [0u8; 8];
            far.read_exact(&mut preface).await.unwrap();
        });
        let error = offer_versions(&mut near, 3, peer_protocol())
            .await
            .unwrap_err();
        old_server.await.unwrap();
        assert!(
            error
                .to_string()
                .contains("without peer protocol negotiation"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn cancelled_sync_exchange_returns_promptly_and_signals_remote_read() {
        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
        let (observed_tx, mut observed_rx) = mpsc::unbounded_channel();
        let (client, server) = serve_test(TEST_LIMITS, move |_, method, body| {
            let entered_tx = entered_tx.clone();
            let observed_tx = observed_tx.clone();
            async move {
                let cancel = body.cancel().expect("cancellable read should carry cancel");
                let _ = entered_tx.send(method);
                cancel.cancelled().await;
                let _ = observed_tx.send(method);
                Err("query cancelled".into())
            }
        })
        .await;

        for method in [
            READ,
            READ_BATCH,
            READ_PARTIAL_RATE,
            READ_WINDOW_NODE,
            VERIFY_BATCH,
        ] {
            let flag = Arc::new(AtomicBool::new(false));
            let c = client.clone();
            let f = Arc::clone(&flag);
            let call = tokio::task::spawn_blocking(move || {
                let started = Instant::now();
                let res = c.call_with_cancel::<_, u8>(2, method, &1u8, Some(f.as_ref()));
                (res, started.elapsed())
            });
            assert_eq!(
                timeout(TIMEOUT, entered_rx.recv()).await.unwrap(),
                Some(method)
            );
            flag.store(true, Ordering::Relaxed);
            let (res, elapsed) = timeout(TIMEOUT, call).await.unwrap().unwrap();
            let err = res.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::Interrupted);
            assert!(
                elapsed < Duration::from_secs(1),
                "cancelled exchange took {elapsed:?}"
            );
            assert_eq!(
                timeout(Duration::from_secs(1), observed_rx.recv())
                    .await
                    .unwrap(),
                Some(method)
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn queued_read_cancelled_before_dispatch_skips_handler_and_preserves_permits() {
        let calls = Arc::new(AtomicU32::new(0));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let release = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
        let calls_ref = Arc::clone(&calls);
        let pre_cancel = Arc::new(AtomicU64::new(0));
        let handler: Handler = Arc::new(move |_, _, _| {
            calls_ref.fetch_add(1, Ordering::Relaxed);
            let started_tx = started_tx.clone();
            let release = Arc::clone(&release);
            Box::pin(async move {
                let _ = started_tx.send(());
                if let Some(rx) = release.lock().await.take() {
                    let _ = rx.await;
                }
                Ok(reply(Ok(1u8)).unwrap().into())
            })
        });
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                reads: 1,
                read_waiters: 2,
                ..TEST_LIMITS
            },
            Arc::clone(&pre_cancel),
        ));
        let conn = Conn::new(&server);

        let now = tokio::time::Instant::now();
        let first = server.admit(&conn, 1, 1, READ, 1, now).unwrap();
        first.deliver.unwrap().send(vec![0]).unwrap();
        timeout(TIMEOUT, started_rx.recv()).await.unwrap().unwrap();

        // Second read sits in read_waiters waiting for the single read permit.
        let second = server.admit(&conn, 2, 1, READ, 1, now).unwrap();
        second.deliver.unwrap().send(vec![0]).unwrap();
        tokio::task::yield_now().await;

        // Cancel stream 2 before dispatch: handler must NOT run a second time.
        let removed = conn.running.lock().remove(&2);
        drop(removed);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(pre_cancel.load(Ordering::Relaxed), 1);

        let _ = release_tx.send(());
        let Some((1, _)) = timeout(TIMEOUT, conn.outbound.recv_test_reply())
            .await
            .unwrap()
        else {
            panic!("expected reply for stream 1");
        };
        drop(
            timeout(TIMEOUT, server.reads.acquire())
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(conn.outbound.try_recv_test_reply().is_none());
    }

    #[tokio::test]
    async fn dispatched_read_holds_permits_until_handler_exits_and_timeout_triggers_cancel() {
        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let release = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
        let handler: Handler = Arc::new(move |_, _, body| {
            let entered_tx = entered_tx.clone();
            let release = Arc::clone(&release);
            Box::pin(async move {
                let cancel = body.cancel().expect("READ should receive cancel");
                let _ = entered_tx.send(Arc::clone(&cancel));
                if let Some(rx) = release.lock().await.take() {
                    let _ = rx.await;
                }
                Ok(reply(Ok(1u8)).unwrap().into())
            })
        });
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                reads: 1,
                data: 1,
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);

        // Admit with an already-expired timestamp so DATA_TIMEOUT triggers immediately
        // after dispatch while the handler is still blocked.
        let incoming = server
            .admit(
                &conn,
                1,
                1,
                READ,
                1,
                tokio::time::Instant::now() - DATA_TIMEOUT + Duration::from_millis(40),
            )
            .unwrap();
        incoming.deliver.unwrap().send(vec![0]).unwrap();
        let cancel = timeout(TIMEOUT, entered_rx.recv()).await.unwrap().unwrap();

        // Wait for DATA_TIMEOUT to fire `finish` and trigger `StreamCancel`.
        timeout(Duration::from_secs(1), cancel.cancelled())
            .await
            .unwrap();
        assert!(cancel.is_cancelled());
        // Permits must NOT be released while the dispatched handler is still blocked!
        assert_eq!(server.reads.available_permits(), 0);
        assert_eq!(server.data.available_permits(), 0);

        // Once the handler exits, both permits return cleanly.
        let _ = release_tx.send(());
        timeout(TIMEOUT, async {
            while server.reads.available_permits() == 0 || server.data.available_permits() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn reused_stream_id_is_not_removed_or_answered_by_stale_cancelled_task() {
        let (old_entered_tx, mut old_entered_rx) = mpsc::unbounded_channel();
        let (old_release_tx, old_release_rx) = oneshot::channel::<()>();
        let old_release = Arc::new(tokio::sync::Mutex::new(Some(old_release_rx)));
        let call_num = Arc::new(AtomicU32::new(0));
        let handler: Handler = Arc::new(move |_, _, _| {
            let n = call_num.fetch_add(1, Ordering::Relaxed);
            let old_entered_tx = old_entered_tx.clone();
            let old_release = Arc::clone(&old_release);
            Box::pin(async move {
                if n == 0 {
                    let _ = old_entered_tx.send(());
                    if let Some(rx) = old_release.lock().await.take() {
                        let _ = rx.await;
                    }
                    Ok(reply(Ok(11u8)).unwrap().into())
                } else {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    Ok(reply(Ok(22u8)).unwrap().into())
                }
            })
        });
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            TEST_LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);

        let now = tokio::time::Instant::now();
        let s1 = server.admit(&conn, 7, 1, READ, 1, now).unwrap();
        s1.deliver.unwrap().send(vec![0]).unwrap();
        timeout(TIMEOUT, old_entered_rx.recv())
            .await
            .unwrap()
            .unwrap();

        // Cancel stream 7 and immediately reopen stream 7 for a fresh request.
        let removed = conn.running.lock().remove(&7);
        drop(removed);
        let s2 = server.admit(&conn, 7, 1, READ, 1, now).unwrap();
        s2.deliver.unwrap().send(vec![0]).unwrap();

        // Let the stale first task finish BEFORE the second task finishes.
        let _ = old_release_tx.send(());
        let Some((7, body)) = timeout(TIMEOUT, conn.outbound.recv_test_reply())
            .await
            .unwrap()
        else {
            panic!("expected reply for reopened stream 7");
        };
        assert_eq!(decode_reply::<u8>(&body).unwrap(), 22u8);
        assert!(conn.outbound.try_recv_test_reply().is_none());
    }

    #[tokio::test]
    async fn replicate_and_backfill_receive_no_cancel_token_and_complete_on_cancel() {
        let saw_none = Arc::new(AtomicU32::new(0));
        let saw_none_ref = Arc::clone(&saw_none);
        let handler: Handler = Arc::new(move |_, method, body| {
            assert!(
                body.cancel().is_none(),
                "non-read method {method} must not receive cancel token"
            );
            saw_none_ref.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                Ok(reply(Ok(method)).unwrap().into())
            })
        });
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            TEST_LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);

        let now = tokio::time::Instant::now();
        for (stream, method) in [(1, REPLICATE), (2, BACKFILL)] {
            let incoming = server.admit(&conn, stream, 1, method, 1, now).unwrap();
            let removed = conn.running.lock().remove(&stream);
            drop(removed);
            incoming.deliver.unwrap().send(vec![0]).unwrap();
        }
        timeout(TIMEOUT, async {
            while saw_none.load(Ordering::Relaxed) < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(saw_none.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn randomized_cancel_and_completion_races_leave_clean_permits_and_memory() {
        let (client, server) = serve_test(TEST_LIMITS, move |_, _, body| async move {
            let cancel = body.cancel();
            if let Some(c) = cancel {
                tokio::select! {
                    () = c.cancelled() => return Err("query cancelled".into()),
                    () = tokio::time::sleep(Duration::from_millis(2)) => {}
                }
            }
            Ok(reply(Ok(99u8)).unwrap())
        })
        .await;
        let memory = QueryMemory::new(4 << 20);
        let mut set = tokio::task::JoinSet::new();
        for worker in 0..8u64 {
            let c = client.clone();
            let mem = Arc::clone(&memory);
            set.spawn_blocking(move || {
                for i in 0..128u64 {
                    let cancel = Arc::new(AtomicBool::new((worker + i) % 3 == 0));
                    let _ = c.call_query_with_cancel(2, READ, &i, &mem, Some(cancel.as_ref()));
                }
            });
        }
        while let Some(res) = set.join_next().await {
            res.unwrap();
        }
        // Subsequent clean call returns exact value and retained query memory is zero.
        let ok = tokio::task::spawn_blocking(move || {
            let raw = client
                .call_query_with_cancel(2, READ, &7u64, &memory, None)
                .unwrap();
            let val: u8 = decode_reply(&raw).unwrap();
            drop(raw);
            (val, memory.used())
        })
        .await
        .unwrap();
        assert_eq!(ok, (99u8, 0));
        server.abort();
    }

    #[tokio::test]
    async fn w8_d1_governance_rpc34_isolated_permits_cancel_and_control_liveness() {
        let release = Arc::new(tokio::sync::Notify::new());
        let entered = Arc::new(AtomicU32::new(0));
        let saw_cancel = Arc::new(AtomicU32::new(0));
        let release_ref = Arc::clone(&release);
        let entered_ref = Arc::clone(&entered);
        let saw_cancel_ref = Arc::clone(&saw_cancel);

        let handler: Handler = Arc::new(move |_, method, body| {
            let release_h = Arc::clone(&release_ref);
            let entered_h = Arc::clone(&entered_ref);
            let saw_cancel_h = Arc::clone(&saw_cancel_ref);
            Box::pin(async move {
                if method == CARDINALITY_STATUS {
                    let cancel = body
                        .cancel()
                        .expect("CARDINALITY_STATUS must receive StreamCancel token");
                    entered_h.fetch_add(1, Ordering::SeqCst);
                    tokio::select! {
                        () = cancel.cancelled() => {
                            saw_cancel_h.fetch_add(1, Ordering::SeqCst);
                            return Err("governance cancelled".into());
                        }
                        () = release_h.notified() => {}
                    }
                    return Ok(reply(Ok(34u8)).unwrap().into());
                }
                Ok(reply(Ok(method)).unwrap().into())
            })
        });

        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            TEST_LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        let now = tokio::time::Instant::now();

        // 1. Saturate all GOVERNANCE_SLOTS with blocked RPC 34 requests.
        for s in 1..=(GOVERNANCE_SLOTS as u32) {
            let r = server
                .admit(&conn, s, 1, CARDINALITY_STATUS, 2, now)
                .expect("governance slot must admit");
            r.deliver.unwrap().send(vec![b'{', b'}']).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while entered.load(Ordering::SeqCst) < GOVERNANCE_SLOTS as u32 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("all governance slots entered");

        // 2. An extra RPC 34 must fail fast with busy (dedicated governance semaphore; deliver is None).
        let extra = server.admit(&conn, 100, 1, CARDINALITY_STATUS, 2, now);
        assert!(
            extra.and_then(|r| r.deliver).is_none(),
            "5th governance RPC must be rejected busy"
        );
        let Some((100, body)) = timeout(TIMEOUT, conn.outbound.recv_test_reply())
            .await
            .unwrap()
        else {
            panic!("expected busy reply for stream 100");
        };
        assert!(decode_reply::<u8>(&body)
            .unwrap_err()
            .to_string()
            .contains("busy"));

        // 3. Control-plane HEARTBEAT and ROUTING MUST proceed immediately without contention.
        for (stream, method) in [(200u32, HEARTBEAT), (201u32, ROUTING)] {
            let r = server
                .admit(&conn, stream, 1, method, 2, now)
                .expect("control method must admit while governance is saturated");
            r.deliver.unwrap().send(vec![b'{', b'}']).unwrap();
            let Some((got_s, body)) =
                timeout(Duration::from_millis(500), conn.outbound.recv_test_reply())
                    .await
                    .unwrap()
            else {
                panic!("expected reply for control stream {stream}");
            };
            assert_eq!(got_s, stream);
            assert_eq!(decode_reply::<u8>(&body).unwrap(), method);
        }

        // 4. Cancelling stream 1 must propagate StreamCancel into the running handler and free its slot.
        let removed = conn.running.lock().remove(&1);
        drop(removed);
        tokio::time::timeout(Duration::from_secs(2), async {
            while saw_cancel.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("governance handler must observe StreamCancel promptly");

        // 5. Release remaining governance handlers cleanly.
        release.notify_waiters();
        let mut completed = 0usize;
        while completed < GOVERNANCE_SLOTS - 1 {
            let Some((_, body)) = timeout(TIMEOUT, conn.outbound.recv_test_reply())
                .await
                .unwrap()
            else {
                panic!("expected governance completion reply");
            };
            assert_eq!(decode_reply::<u8>(&body).unwrap(), 34u8);
            completed += 1;
        }
        assert_eq!(server.governance.available_permits(), GOVERNANCE_SLOTS);
    }

    struct TrackedBytes {
        data: Vec<u8>,
        live: Arc<std::sync::atomic::AtomicUsize>,
        dropped: Option<oneshot::Sender<()>>,
    }

    impl AsRef<[u8]> for TrackedBytes {
        fn as_ref(&self) -> &[u8] {
            &self.data
        }
    }

    impl Drop for TrackedBytes {
        fn drop(&mut self) {
            self.live.fetch_sub(self.data.len(), Ordering::SeqCst);
            if let Some(tx) = self.dropped.take() {
                let _ = tx.send(());
            }
        }
    }

    fn ok_json_payload(len: usize) -> Vec<u8> {
        let mut data = vec![b'a'; len];
        let (prefix, suffix) = (br#"{"Ok":""#, br#""}"#);
        data[..prefix.len()].copy_from_slice(prefix);
        data[len - suffix.len()..].copy_from_slice(suffix);
        data
    }

    fn bound_query_reply(qmem: &Arc<QueryMemory>, len: usize) -> Result<Bytes, String> {
        let data = ok_json_payload(len);
        let mut res = qmem.reservation();
        res.add(data.capacity())
            .map_err(|_| QUERY_BUSY.to_owned())?;
        res.bind(data).map_err(|_| QUERY_BUSY.to_owned())
    }

    fn tracked_reply_bytes(
        len: usize,
        live: &Arc<std::sync::atomic::AtomicUsize>,
        peak: &Arc<std::sync::atomic::AtomicUsize>,
        dropped: Option<oneshot::Sender<()>>,
    ) -> Bytes {
        let data = ok_json_payload(len);
        let after = live.fetch_add(len, Ordering::SeqCst) + len;
        peak.fetch_max(after, Ordering::SeqCst);
        Bytes::from_owner(TrackedBytes {
            data,
            live: Arc::clone(live),
            dropped,
        })
    }

    fn bind_listener_small_buf() -> TcpListener {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        let _ = socket.set_send_buffer_size(32 << 10);
        let _ = socket.set_recv_buffer_size(32 << 10);
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        socket.listen(128).unwrap()
    }

    async fn connect_raw_tls_small_buf(
        addr: SocketAddr,
        client_id: u64,
        target_id: u64,
    ) -> tokio_rustls::client::TlsStream<TcpStream> {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        let _ = socket.set_recv_buffer_size(32 << 10);
        let _ = socket.set_send_buffer_size(32 << 10);
        let tcp = socket.connect(addr).await.unwrap();
        let _ = tcp.set_nodelay(true);
        let tls_cfg = peer_tls::test_tls(PeerIdentity::Node(client_id)).client();
        let mut tls = tokio_rustls::TlsConnector::from(tls_cfg)
            .connect(PeerIdentity::Node(target_id).server_name().unwrap(), tcp)
            .await
            .unwrap();
        offer_versions(&mut tls, target_id, peer_protocol())
            .await
            .unwrap();
        tls
    }

    fn encode_request_frame(stream: u32, method: u8, body: &[u8]) -> Vec<u8> {
        let mut frame = Vec::new();
        let total = (body.len() as u32).to_be_bytes();
        let prefix = [method, total[0], total[1], total[2], total[3]];
        put_frame(&mut frame, stream, KIND_REQUEST, &prefix, body);
        frame
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn w3e_slow_consumer_outbound_bytes_are_bounded_and_healthy_peer_stays_unblocked() {
        let listener = bind_listener_small_buf();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
        let healthy_client = PeerRpc::for_test(3, Arc::clone(&peers));

        let live_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server_query_mem = QueryMemory::new(2 << 20);
        let live_h = Arc::clone(&live_bytes);
        let peak_h = Arc::clone(&peak_bytes);
        let qmem_h = Arc::clone(&server_query_mem);

        let reply_size = 256 << 10;
        let server_task = tokio::spawn(server_rpc.serve_with(
            listener,
            move |_, method, _| {
                let live = Arc::clone(&live_h);
                let peak = Arc::clone(&peak_h);
                let qmem = Arc::clone(&qmem_h);
                async move {
                    match method {
                        METADATA_READ => Ok(tracked_reply_bytes(reply_size, &live, &peak, None)),
                        READ => bound_query_reply(&qmem, 64 << 10),
                        HEARTBEAT => Ok(Bytes::from(reply(Ok(HEARTBEAT)).unwrap())),
                        _ => Ok(Bytes::from(reply(Ok(method)).unwrap())),
                    }
                }
            },
            TEST_LIMITS,
        ));

        // Slow peer (node-1) completes handshake and NEVER reads replies, while
        // continuously sending requests + pings so the reader idle timer never trips.
        let mut slow = connect_raw_tls_small_buf(addr, 1, 2).await;
        let total_requests = 48u32; // 48 * 256 KiB = 12 MiB if unbounded
        let mut closed_early = false;
        for stream in 1..=total_requests {
            let mut req = encode_request_frame(stream, METADATA_READ, b"null");
            put_frame(&mut req, 0, KIND_PING, &[], &[]);
            if slow.write_all(&req).await.is_err() || slow.flush().await.is_err() {
                closed_early = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // Healthy peer (node-3) must remain completely unblocked while slow peer is stalled.
        for _ in 0..4 {
            let hb: u8 = timeout(
                Duration::from_secs(1),
                healthy_client.call_async(2, HEARTBEAT, &(), Duration::from_secs(1)),
            )
            .await
            .expect("healthy heartbeat timed out")
            .expect("healthy heartbeat failed");
            assert_eq!(hb, HEARTBEAT);
            let body: String = timeout(
                Duration::from_secs(1),
                healthy_client.call_async(2, READ, &(), Duration::from_secs(1)),
            )
            .await
            .expect("healthy read timed out")
            .expect("healthy read failed");
            assert!(!body.is_empty());
        }

        // Even while slow peer keeps pinging without reading, the server must bound
        // retained outbound bytes well below the 12 MiB total and drain them promptly.
        let peak = peak_bytes.load(Ordering::SeqCst);
        assert!(
            peak <= 6 << 20,
            "unbounded outbound reply queue: peak retained bytes = {peak} (expected <= 6 MiB, closed_early={closed_early})"
        );

        let drain_deadline = Instant::now() + Duration::from_secs(4);
        while live_bytes.load(Ordering::SeqCst) > 0 && Instant::now() < drain_deadline {
            let mut ping = Vec::new();
            put_frame(&mut ping, 0, KIND_PING, &[], &[]);
            let _ = slow.write_all(&ping).await;
            let _ = slow.flush().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            live_bytes.load(Ordering::SeqCst),
            0,
            "stalled slow consumer outbound buffers were not drained after write timeout / cap"
        );
        assert_eq!(server_query_mem.used(), 0);
        drop(slow);
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn w3e_cancel_drains_queued_unsent_reply_before_writer_unblocks_and_reuses_conn() {
        let listener = bind_listener_small_buf();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));

        let live_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (blocker_done_tx, mut blocker_done_rx) = mpsc::unbounded_channel::<()>();
        let (s2_done_tx, s2_done_rx) = oneshot::channel::<()>();
        let (s2_drop_tx, mut s2_drop_rx) = oneshot::channel::<()>();
        let s2_done_slot = Arc::new(Mutex::new(Some(s2_done_tx)));
        let s2_drop_slot = Arc::new(Mutex::new(Some(s2_drop_tx)));

        let live_h = Arc::clone(&live_bytes);
        let peak_h = Arc::clone(&peak_bytes);
        let server_task = tokio::spawn(server_rpc.serve_with(
            listener,
            move |_, method, body| {
                let live = Arc::clone(&live_h);
                let peak = Arc::clone(&peak_h);
                let blocker_done = blocker_done_tx.clone();
                let s2_done = Arc::clone(&s2_done_slot);
                let s2_drop = Arc::clone(&s2_drop_slot);
                async move {
                    if method == READ && body.as_ref() == b"blocker" {
                        // Blocker reply: fill kernel TCP buffers until the writer stalls.
                        let bytes = tracked_reply_bytes(2 << 20, &live, &peak, None);
                        let _ = blocker_done.send(());
                        Ok(bytes)
                    } else if method == READ && body.as_ref() == b"cancel_me" {
                        // Stream 2: queued behind the stalled blocker without sending its header.
                        let bytes =
                            tracked_reply_bytes(256 << 10, &live, &peak, s2_drop.lock().take());
                        if let Some(tx) = s2_done.lock().take() {
                            let _ = tx.send(());
                        }
                        Ok(bytes)
                    } else {
                        Ok(Bytes::from(reply(Ok(33u8)).unwrap()))
                    }
                }
            },
            Limits {
                conn_outbound_bytes: 16 << 20,
                server_outbound_bytes: 32 << 20,
                write_timeout: Duration::from_secs(5),
                ..TEST_LIMITS
            },
        ));

        let mut tls = connect_raw_tls_small_buf(addr, 1, 2).await;

        // 1. Send blocker stream(s) without reading until `live_bytes > 0` stays
        //    pinned after a brief settle, proving the server writer is deterministically
        //    stalled inside `write_all` on both macOS and large-buffer Linux kernels.
        let mut expected_blockers: std::collections::BTreeSet<u32> =
            std::collections::BTreeSet::new();
        for blocker_stream in 10u32..16u32 {
            tls.write_all(&encode_request_frame(blocker_stream, READ, b"blocker"))
                .await
                .unwrap();
            tls.flush().await.unwrap();
            expected_blockers.insert(blocker_stream);
            timeout(Duration::from_secs(2), blocker_done_rx.recv())
                .await
                .expect("blocker handler did not complete")
                .expect("blocker notification channel closed");
            tokio::time::sleep(Duration::from_millis(60)).await;
            if live_bytes.load(Ordering::SeqCst) > 0 {
                break;
            }
        }
        assert!(
            live_bytes.load(Ordering::SeqCst) > 0,
            "server writer did not stall after {} MiB of unread blocker replies",
            expected_blockers.len() * 2
        );

        // 2. Send stream 2; wait until its handler has returned and enqueued its reply
        //    behind the stalled blocker, verifying it has not been flushed or dropped yet.
        tls.write_all(&encode_request_frame(2, READ, b"cancel_me"))
            .await
            .unwrap();
        tls.flush().await.unwrap();
        timeout(Duration::from_secs(2), s2_done_rx)
            .await
            .expect("stream 2 handler did not complete")
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            s2_drop_rx.try_recv().is_err(),
            "stream 2 reply was already drained before KIND_CANCEL was sent"
        );

        // 3. Cancel stream 2 while the blocker is STILL stalling the writer.
        let mut cancel_frame = Vec::new();
        put_frame(&mut cancel_frame, 2, KIND_CANCEL, &[], &[]);
        tls.write_all(&cancel_frame).await.unwrap();
        tls.flush().await.unwrap();

        // Stream 2's queued unsent reply must be evicted & dropped immediately while
        // the client has NOT yet resumed reading any blocker reply!
        timeout(Duration::from_millis(800), s2_drop_rx)
            .await
            .expect("cancelled queued unsent reply was not immediately evicted and dropped")
            .unwrap();

        // 4. Resume reading all blocker replies and send stream 3 on the SAME reused connection.
        tls.write_all(&encode_request_frame(3, READ, b"3"))
            .await
            .unwrap();
        tls.flush().await.unwrap();

        let mut received_blockers: std::collections::BTreeSet<u32> =
            std::collections::BTreeSet::new();
        let mut got_stream_3 = false;
        let mut got_stream_2_reply = false;
        let mut incoming: HashMap<u32, (usize, Vec<u8>)> = HashMap::new();
        timeout(Duration::from_secs(5), async {
            while !(received_blockers == expected_blockers && got_stream_3) {
                let (stream, kind, len) = read_header(&mut tls).await.unwrap();
                match kind {
                    KIND_REPLY => {
                        let total = tls.read_u32().await.unwrap() as usize;
                        let mut buf = vec![0u8; len - REPLY_PREFIX_LEN];
                        tls.read_exact(&mut buf).await.unwrap();
                        if stream == 2 {
                            got_stream_2_reply = true;
                        }
                        if buf.len() == total {
                            if expected_blockers.contains(&stream) {
                                received_blockers.insert(stream);
                            } else if stream == 3 {
                                assert_eq!(decode_reply::<u8>(&buf).unwrap(), 33u8);
                                got_stream_3 = true;
                            }
                        } else {
                            incoming.insert(stream, (total, buf));
                        }
                    }
                    KIND_DATA => {
                        let mut chunk = vec![0u8; len];
                        tls.read_exact(&mut chunk).await.unwrap();
                        if let Some((total, buf)) = incoming.get_mut(&stream) {
                            buf.extend_from_slice(&chunk);
                            if buf.len() == *total {
                                let (_, done) = incoming.remove(&stream).unwrap();
                                if expected_blockers.contains(&stream) {
                                    received_blockers.insert(stream);
                                } else if stream == 3 {
                                    assert_eq!(decode_reply::<u8>(&done).unwrap(), 33u8);
                                    got_stream_3 = true;
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("reused connection did not deliver blocker and stream 3 replies");
        assert!(
            !got_stream_2_reply,
            "cancelled stream 2 reply must not be sent"
        );
        timeout(Duration::from_secs(1), async {
            while live_bytes.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("live_bytes did not return to zero after draining blocker replies");
        drop(tls);
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn w3e_connection_close_drains_all_queued_replies_and_query_memory() {
        let listener = bind_listener_small_buf();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));

        let server_query_mem = QueryMemory::new(8 << 20);
        let qmem_h = Arc::clone(&server_query_mem);
        let (enqueued_tx, mut enqueued_rx) = mpsc::unbounded_channel::<u32>();
        let server_task = tokio::spawn(server_rpc.serve_with(
            listener,
            move |_, _method, _| {
                let qmem = Arc::clone(&qmem_h);
                let tx = enqueued_tx.clone();
                async move {
                    let bound = bound_query_reply(&qmem, 512 << 10)?;
                    let _ = tx.send(1);
                    Ok(bound)
                }
            },
            TEST_LIMITS,
        ));

        let mut slow = connect_raw_tls_small_buf(addr, 1, 2).await;
        for stream in 1..=6u32 {
            slow.write_all(&encode_request_frame(stream, READ, b"null"))
                .await
                .unwrap();
        }
        slow.flush().await.unwrap();
        for _ in 0..4 {
            let _ = timeout(Duration::from_secs(2), enqueued_rx.recv()).await;
        }
        // Abruptly close the client connection without reading any replies.
        drop(slow);

        timeout(Duration::from_secs(2), async {
            while server_query_mem.used() > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("server query memory did not drain to zero after connection close");
        server_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn w3e_slow_read_consumer_does_not_starve_healthy_peer_query_memory() {
        let listener = bind_listener_small_buf();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
        let healthy_client = PeerRpc::for_test(3, Arc::clone(&peers));

        // 8 MiB node QueryMemory; `serve_budgeted` scales single-connection
        // outbound budget to query_bytes / 4 = 2 MiB so one slow peer cannot
        // pin all node QueryMemory.
        let query_budget = 8 << 20;
        let server_query_mem = QueryMemory::new(query_budget);
        let qmem_h = Arc::clone(&server_query_mem);
        let server_task = tokio::spawn(server_rpc.serve_budgeted(
            listener,
            4,
            query_budget,
            move |_, method, _| {
                let qmem = Arc::clone(&qmem_h);
                async move {
                    if method == READ {
                        bound_query_reply(&qmem, 512 << 10)
                    } else {
                        Ok(Bytes::from(reply(Ok(method)).unwrap()))
                    }
                }
            },
        ));

        // Slow peer (node-1) sends 20 READ requests (10 MiB > 8 MiB QueryMemory) without reading.
        let mut slow = connect_raw_tls_small_buf(addr, 1, 2).await;
        for stream in 1..=20u32 {
            if slow
                .write_all(&encode_request_frame(stream, READ, b"null"))
                .await
                .is_err()
                || slow.flush().await.is_err()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Healthy peer (node-3) must NOT suffer QUERY_BUSY (503) starvation.
        for _ in 0..4 {
            let body: String = timeout(
                Duration::from_secs(2),
                healthy_client.call_async(2, READ, &(), Duration::from_secs(2)),
            )
            .await
            .expect("healthy read timed out")
            .expect("healthy read starved by slow consumer");
            assert!(body.len() > 400_000);
        }

        drop(slow);
        timeout(Duration::from_secs(2), async {
            while server_query_mem.used() > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("server query memory did not return to zero");
        server_task.abort();
    }

    #[tokio::test]
    async fn w3e_server_wide_outbound_budget_caps_multiple_slow_connections_and_drains_cleanly() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async move { Ok(Bytes::from(vec![b'x'; 256 << 10])) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                conn_outbound_bytes: 512 << 10,
                server_outbound_bytes: 768 << 10,
                conn_outbound_messages: 16,
                write_timeout: Duration::from_millis(250),
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));

        let conn_a = Conn::new(&server);
        let conn_b = Conn::new(&server);
        let payload = Bytes::from(vec![b'a'; 256 << 10]);

        // Conn A queues 2 * 256 KiB = 512 KiB (hits conn A limit).
        assert!(matches!(
            conn_a.outbound.try_push_reply(1, payload.clone(), false),
            PushOutcome::Pushed
        ));
        assert!(matches!(
            conn_a.outbound.try_push_reply(2, payload.clone(), false),
            PushOutcome::Pushed
        ));
        assert!(matches!(
            conn_a.outbound.try_push_reply(3, payload.clone(), false),
            PushOutcome::Full
        ));
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 512 << 10);

        // Conn B queues 1 * 256 KiB -> total 768 KiB (hits server-wide limit).
        assert!(matches!(
            conn_b.outbound.try_push_reply(1, payload.clone(), false),
            PushOutcome::Pushed
        ));
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 768 << 10);
        // Conn B's 2nd 256 KiB must be rejected by server-wide cap even though conn B < 512 KiB.
        assert!(matches!(
            conn_b.outbound.try_push_reply(2, payload.clone(), false),
            PushOutcome::Full
        ));
        // Control-plane small reply still passes through headroom without starvation.
        let small_control = Bytes::from(reply(Ok(HEARTBEAT)).unwrap());
        assert!(matches!(
            conn_b.outbound.try_push_reply(99, small_control, true),
            PushOutcome::Pushed
        ));
        // Drain the small control reply (prioritized ahead of bulk active replies)
        // before verifying the exact byte boundary on Conn B.
        assert_eq!(
            conn_b.outbound.try_recv_test_reply().map(|(s, _)| s),
            Some(99)
        );

        // Cancelling stream 2 on Conn A immediately frees 256 KiB globally so Conn B can proceed.
        conn_a.outbound.cancel_unsent_reply(2);
        assert!(matches!(
            conn_b.outbound.try_push_reply(2, payload, false),
            PushOutcome::Pushed
        ));

        // Closing both connections drains server-wide counter back to exact zero.
        conn_a.outbound.close(false);
        conn_b.outbound.close(false);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_backpressure_wait_unblocks_on_drain_and_drops_immediately_on_cancel() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        // 512 KiB conn & server cap, 1 queued data message slot so waiting replies
        // must reserve byte budget inside the 512 KiB cap before parking on msg_limit.
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                conn_outbound_bytes: 512 << 10,
                server_outbound_bytes: 512 << 10,
                conn_outbound_messages: 1,
                write_timeout: Duration::from_secs(2),
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        let live = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let chunk_len = 160 << 10; // 3 * 160 KiB = 480 KiB <= 512 KiB; 4th would be 640 KiB > 512 KiB.

        // Stream 1 fills the 1-message queue slot (160 KiB).
        assert!(matches!(
            conn.outbound.try_push_reply(
                1,
                tracked_reply_bytes(chunk_len, &live, &peak, None),
                false
            ),
            PushOutcome::Pushed
        ));
        assert_eq!(conn.outbound.conn_data_used(), chunk_len);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), chunk_len);

        // Stream 2 reserves 160 KiB (accounted immediately) and waits on message slot.
        let cancel2 = StreamCancel::new();
        let (tx2, _rx2) = oneshot::channel();
        conn.running.lock().insert(
            2,
            Running {
                _cancel: tx2,
                stream_cancel: Arc::clone(&cancel2),
            },
        );
        let (drop2_tx, drop2_rx) = oneshot::channel();
        let body2 = tracked_reply_bytes(chunk_len, &live, &peak, Some(drop2_tx));
        let conn2 = Arc::clone(&conn);
        let c2 = Arc::clone(&cancel2);
        let finish2 = tokio::spawn(async move {
            conn2.finish(2, READ, &c2, Some(Ok(body2))).await;
        });

        // Stream 3 also reserves 160 KiB (total 480 KiB <= 512 KiB) and waits on message slot.
        let cancel3 = StreamCancel::new();
        let (tx3, _rx3) = oneshot::channel();
        conn.running.lock().insert(
            3,
            Running {
                _cancel: tx3,
                stream_cancel: Arc::clone(&cancel3),
            },
        );
        let body3 = tracked_reply_bytes(chunk_len, &live, &peak, None);
        let conn3 = Arc::clone(&conn);
        let c3 = Arc::clone(&cancel3);
        let finish3 = tokio::spawn(async move {
            conn3.finish(3, READ, &c3, Some(Ok(body3))).await;
        });

        timeout(Duration::from_millis(500), async {
            while server.outbound_bytes.load(Ordering::Acquire) < 3 * chunk_len {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("waiting replies did not account their bytes under outbound cap");
        assert!(!finish2.is_finished());
        assert!(!finish3.is_finished());
        // Queued + waiting live bytes match accounted bytes and remain strictly <= 512 KiB.
        assert_eq!(live.load(Ordering::SeqCst), 3 * chunk_len);
        assert_eq!(conn.outbound.conn_data_used(), 3 * chunk_len);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 3 * chunk_len);
        assert!(peak.load(Ordering::SeqCst) <= 512 << 10);

        // Stream 4 (160 KiB) would push total to 640 KiB > 512 KiB: must drop immediately
        // and answer with bounded BUSY via isolated ControlError bucket without waiting.
        let cancel4 = StreamCancel::new();
        let (tx4, _rx4) = oneshot::channel();
        conn.running.lock().insert(
            4,
            Running {
                _cancel: tx4,
                stream_cancel: Arc::clone(&cancel4),
            },
        );
        let (drop4_tx, drop4_rx) = oneshot::channel();
        let body4 = tracked_reply_bytes(chunk_len, &live, &peak, Some(drop4_tx));
        conn.finish(4, READ, &cancel4, Some(Ok(body4))).await;
        timeout(Duration::from_millis(500), drop4_rx)
            .await
            .expect("over-budget reply was not dropped immediately")
            .unwrap();
        assert_eq!(live.load(Ordering::SeqCst), 3 * chunk_len);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 3 * chunk_len);
        assert!(!conn.outbound.is_closed());
        // Drain stream 4's small BUSY error reply (prioritized in small queue).
        let (s4, b4) = conn.outbound.try_recv_test_reply().unwrap();
        assert_eq!(s4, 4);
        assert!(decode_reply::<()>(b4.as_ref()).is_err());

        // Cancelling waiting stream 2 wakes it immediately, drops its payload, and
        // decrements both per-conn and server counters by 160 KiB right away.
        let removed2 = conn.running.lock().remove(&2);
        drop(removed2);
        timeout(Duration::from_millis(500), drop2_rx)
            .await
            .expect("cancelled backpressured reply was not dropped promptly")
            .unwrap();
        timeout(Duration::from_millis(500), finish2)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live.load(Ordering::SeqCst), 2 * chunk_len);
        assert_eq!(conn.outbound.conn_data_used(), 2 * chunk_len);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 2 * chunk_len);

        // Draining stream 1 wakes waiting stream 3 so it completes and enqueues cleanly.
        let (s1, b1) = conn.outbound.try_recv_test_reply().unwrap();
        assert_eq!(s1, 1);
        drop(b1);
        timeout(Duration::from_millis(500), finish3)
            .await
            .unwrap()
            .unwrap();
        let (s3, b3) = conn.outbound.try_recv_test_reply().unwrap();
        assert_eq!(s3, 3);
        drop(b3);
        assert_eq!(live.load(Ordering::SeqCst), 0);
        assert_eq!(conn.outbound.conn_data_used(), 0);
        assert_eq!(conn.outbound.conn_ctrl_used(), 0);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_empty_queue_oversized_reply_cannot_breach_caps_or_close_healthy_peer() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                conn_outbound_bytes: 2 << 20,
                server_outbound_bytes: 4 << 20,
                conn_outbound_messages: 16,
                write_timeout: Duration::from_secs(2),
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let conn_a = Conn::new(&server);
        let conn_b = Conn::new(&server);

        // Simulate conn A attempting to finish an empty-queue 5 MiB reply (> 2 MiB conn / 4 MiB server).
        let cancel_a = StreamCancel::new();
        let (tx_a, _rx_a) = oneshot::channel();
        conn_a.running.lock().insert(
            1,
            Running {
                _cancel: tx_a,
                stream_cancel: Arc::clone(&cancel_a),
            },
        );
        let oversized = Bytes::from(vec![b'x'; 5 << 20]);
        conn_a.finish(1, READ, &cancel_a, Some(Ok(oversized))).await;

        assert!(
            server.outbound_bytes.load(Ordering::Acquire) <= 4 << 20,
            "empty-queue 5 MiB reply breached 4 MiB server cap: {}",
            server.outbound_bytes.load(Ordering::Acquire)
        );

        // Healthy conn B must still receive BUSY error replies and control replies without being closed.
        conn_b.reply_error(1, BUSY.into());
        assert!(
            !conn_b.outbound.is_closed(),
            "healthy conn B was closed after conn A attempted an oversized reply"
        );
        let small_control = Bytes::from(reply(Ok(HEARTBEAT)).unwrap());
        assert!(
            matches!(
                conn_b.outbound.try_push_reply(2, small_control, true),
                PushOutcome::Pushed
            ),
            "healthy conn B control reply was starved by conn A"
        );
        assert!(!conn_b.outbound.is_closed());

        conn_a.outbound.close(false);
        conn_b.outbound.close(false);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_waiting_plus_queued_live_bytes_never_exceed_caps() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                conn_outbound_bytes: 256 << 10,
                server_outbound_bytes: 512 << 10,
                conn_outbound_messages: 16,
                write_timeout: Duration::from_millis(500),
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        let live = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        // Stream 1 fills the 256 KiB per-conn budget.
        let cancel1 = StreamCancel::new();
        let (tx1, _rx1) = oneshot::channel();
        conn.running.lock().insert(
            1,
            Running {
                _cancel: tx1,
                stream_cancel: Arc::clone(&cancel1),
            },
        );
        conn.finish(
            1,
            READ,
            &cancel1,
            Some(Ok(tracked_reply_bytes(256 << 10, &live, &peak, None))),
        )
        .await;

        // Streams 2 and 3 attempt to finish 256 KiB each while stream 1 is queued.
        let mut tasks = Vec::new();
        for stream in [2u32, 3u32] {
            let cancel = StreamCancel::new();
            let (tx, _rx) = oneshot::channel();
            conn.running.lock().insert(
                stream,
                Running {
                    _cancel: tx,
                    stream_cancel: Arc::clone(&cancel),
                },
            );
            let conn_c = Arc::clone(&conn);
            let live_c = Arc::clone(&live);
            let peak_c = Arc::clone(&peak);
            tasks.push(tokio::spawn(async move {
                let body = tracked_reply_bytes(256 << 10, &live_c, &peak_c, None);
                conn_c.finish(stream, READ, &cancel, Some(Ok(body))).await;
            }));
        }

        tokio::time::sleep(Duration::from_millis(40)).await;
        // Total live bytes across queued + waiting must NEVER exceed the server cap (512 KiB).
        let observed_live = live.load(Ordering::SeqCst);
        let observed_peak = peak.load(Ordering::SeqCst);
        assert!(
            observed_live <= 256 << 10,
            "live bytes (queued + waiting) breached per-conn 256 KiB cap: live={observed_live}, peak={observed_peak}"
        );
        assert!(
            observed_peak <= 512 << 10,
            "peak live bytes breached 512 KiB server cap: peak={observed_peak}"
        );

        for task in tasks {
            let _ = timeout(Duration::from_secs(2), task).await;
        }
        conn.outbound.close(false);
        assert_eq!(live.load(Ordering::SeqCst), 0);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_error_reply_is_bounded_and_isolated_from_full_data_budget() {
        // 1. Oversized error strings (ASCII, heavily escaped quotes, and multibyte UTF-8) must be bounded.
        let long_ascii = "e".repeat(128 << 10);
        let encoded_ascii = error_reply(long_ascii);
        assert!(
            encoded_ascii.len() <= 1024,
            "oversized ASCII error reply was not bounded: {} bytes",
            encoded_ascii.len()
        );
        let decoded: Result<(), String> = serde_json::from_slice(&encoded_ascii).unwrap();
        assert!(decoded.is_err());

        let long_quotes = "\"".repeat(32 << 10);
        let encoded_quotes = error_reply(long_quotes);
        assert!(
            encoded_quotes.len() <= 1024,
            "oversized escaped error reply was not bounded: {} bytes",
            encoded_quotes.len()
        );
        let decoded_q: Result<(), String> = serde_json::from_slice(&encoded_quotes).unwrap();
        assert!(decoded_q.is_err());

        let long_utf8 = "中".repeat(16 << 10);
        let encoded_utf8 = error_reply(long_utf8);
        assert!(
            encoded_utf8.len() <= 1024,
            "oversized UTF-8 error reply was not bounded: {} bytes",
            encoded_utf8.len()
        );
        let decoded_u: Result<(), String> = serde_json::from_slice(&encoded_utf8).unwrap();
        assert!(decoded_u.is_err());

        let long_emoji = "😀".repeat(8 << 10);
        let encoded_emoji = error_reply(long_emoji);
        assert!(
            encoded_emoji.len() <= 1024,
            "oversized 4-byte UTF-8 error reply was not bounded: {} bytes",
            encoded_emoji.len()
        );
        let decoded_emoji: Result<(), String> = serde_json::from_slice(&encoded_emoji).unwrap();
        assert!(decoded_emoji.is_err());

        let long_ctrl = "\u{0000}".repeat(1024);
        let encoded_ctrl = error_reply(long_ctrl);
        assert!(
            encoded_ctrl.len() <= 1024,
            "oversized control-char error reply was not bounded: {} bytes",
            encoded_ctrl.len()
        );
        let decoded_ctrl: Result<(), String> = serde_json::from_slice(&encoded_ctrl).unwrap();
        assert!(decoded_ctrl.is_err());

        // 2. When slow connections fill 100% of server data outbound budget, healthy conn B
        //    must still receive BUSY errors and control replies without being closed.
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                conn_outbound_bytes: 256 << 10,
                server_outbound_bytes: 512 << 10,
                conn_outbound_messages: 16,
                write_timeout: Duration::from_secs(2),
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let conn_a = Conn::new(&server);
        let conn_c = Conn::new(&server);
        let conn_b = Conn::new(&server);
        let chunk = Bytes::from(vec![b'd'; 256 << 10]);

        assert!(matches!(
            conn_a.outbound.try_push_reply(1, chunk.clone(), false),
            PushOutcome::Pushed
        ));
        assert!(matches!(
            conn_c.outbound.try_push_reply(1, chunk, false),
            PushOutcome::Pushed
        ));
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 512 << 10);

        for stream in 1..=8u32 {
            conn_b.reply_error(stream, "x".repeat(64 << 10));
        }
        assert!(
            !conn_b.outbound.is_closed(),
            "healthy conn B was closed while sending bounded error replies under full data budget"
        );
        let small_control = Bytes::from(reply(Ok(HEARTBEAT)).unwrap());
        assert!(matches!(
            conn_b.outbound.try_push_reply(99, small_control, true),
            PushOutcome::Pushed
        ));
        assert!(!conn_b.outbound.is_closed());

        conn_a.outbound.close(false);
        conn_c.outbound.close(false);
        conn_b.outbound.close(false);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn w3e_oversized_or_congested_peer_keeps_healthy_peer_alive_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
        let peer_a = PeerRpc::for_test(1, Arc::clone(&peers));
        let peer_b = PeerRpc::for_test(3, Arc::clone(&peers));

        // 8 MiB query budget -> serve_budgeted sets 2 MiB per-conn / 4 MiB server outbound caps.
        let server_task = tokio::spawn(server_rpc.serve_budgeted(
            listener,
            4,
            8 << 20,
            move |sender, method, _| async move {
                if method == HEARTBEAT {
                    return Ok(Bytes::from(reply(Ok(HEARTBEAT)).unwrap()));
                }
                if sender == 1 {
                    // Peer A attempts to trigger a 5 MiB empty-queue reply (> 2 MiB / 4 MiB caps).
                    return Ok(Bytes::from(
                        reply(Ok("x".repeat(5 << 20))).expect("encode oversized reply"),
                    ));
                }
                Ok(Bytes::from(reply(Ok("healthy-ok".to_string())).unwrap()))
            },
        ));

        // Peer A's oversized 5 MiB reply must be rejected cleanly with a bounded RPC error,
        // without tearing down the connection or starving Peer B.
        let err_a = timeout(
            Duration::from_secs(2),
            peer_a.call_async::<_, String>(2, READ, &(), Duration::from_secs(2)),
        )
        .await
        .expect("peer A oversized call timed out")
        .expect_err("peer A 5 MiB reply must be rejected under 2 MiB conn cap");
        assert_eq!(err_a.kind(), io::ErrorKind::Other);
        assert!(
            err_a.to_string().contains("outbound budget"),
            "unexpected error for oversized reply: {err_a}"
        );

        // Peer B stays alive and receives both normal READ and HEARTBEAT responses cleanly.
        let resp_b: String = timeout(
            Duration::from_secs(2),
            peer_b.call_async(2, READ, &(), Duration::from_secs(2)),
        )
        .await
        .expect("peer B read timed out")
        .expect("peer B read failed after peer A oversized reply");
        assert_eq!(resp_b, "healthy-ok");

        let hb_b: u8 = timeout(
            Duration::from_secs(2),
            peer_b.call_async(2, HEARTBEAT, &(), Duration::from_secs(2)),
        )
        .await
        .expect("peer B heartbeat timed out")
        .expect("peer B heartbeat failed");
        assert_eq!(hb_b, HEARTBEAT);

        // Peer A itself remains usable for normal-sized control traffic too.
        let hb_a: u8 = timeout(
            Duration::from_secs(2),
            peer_a.call_async(2, HEARTBEAT, &(), Duration::from_secs(2)),
        )
        .await
        .expect("peer A follow-up heartbeat timed out")
        .expect("peer A connection should stay alive after bounded rejection");
        assert_eq!(hb_a, HEARTBEAT);

        server_task.abort();

        // Phase 2: Saturate server-wide data outbound cap across two slow non-reading peers
        // and verify healthy peer B receives clean RPC BUSY (never closed/EOF) plus HEARTBEAT.
        let listener2 = bind_listener_small_buf();
        let addr2 = listener2.local_addr().unwrap();
        let peers2 = Arc::new(BTreeMap::from([(1, addr2), (2, addr2), (3, addr2)]));
        let server_rpc2 = PeerRpc::for_test(2, Arc::clone(&peers2));
        let peer_b2 = PeerRpc::for_test(3, Arc::clone(&peers2));
        let server_task2 = tokio::spawn(server_rpc2.serve_with(
            listener2,
            move |sender, method, _| async move {
                if method == HEARTBEAT {
                    return Ok(Bytes::from(reply(Ok(HEARTBEAT)).unwrap()));
                }
                if sender == 1 {
                    return Ok(Bytes::from(
                        reply(Ok("z".repeat(256 << 10))).expect("encode slow reply"),
                    ));
                }
                Ok(Bytes::from(reply(Ok("ok".to_string())).unwrap()))
            },
            Limits {
                conn_outbound_bytes: 512 << 10,
                server_outbound_bytes: 1024 << 10,
                conn_outbound_messages: 16,
                write_timeout: Duration::from_secs(2),
                ..TEST_LIMITS
            },
        ));

        let mut slow1 = connect_raw_tls_small_buf(addr2, 1, 2).await;
        let mut slow2 = connect_raw_tls_small_buf(addr2, 1, 2).await;
        for stream in 1..=6u32 {
            let _ = slow1
                .write_all(&encode_request_frame(stream, READ, b"null"))
                .await;
            let _ = slow2
                .write_all(&encode_request_frame(stream, READ, b"null"))
                .await;
        }
        let _ = slow1.flush().await;
        let _ = slow2.flush().await;
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Healthy peer B must stay alive: READ returns either Ok("ok") or RPC BUSY (Other),
        // never connection close/reset/EOF, and HEARTBEAT always succeeds.
        for _ in 0..4 {
            match timeout(
                Duration::from_secs(2),
                peer_b2.call_async::<_, String>(2, READ, &(), Duration::from_secs(2)),
            )
            .await
            .expect("peer B read timed out under congested server")
            {
                Ok(val) => assert_eq!(val, "ok"),
                Err(err) => {
                    assert_eq!(
                        err.kind(),
                        io::ErrorKind::Other,
                        "healthy peer B suffered transport close instead of clean BUSY: {err}"
                    );
                    assert!(
                        err.to_string().contains(BUSY),
                        "unexpected non-BUSY error under congestion: {err}"
                    );
                }
            }
            let hb: u8 = timeout(
                Duration::from_secs(2),
                peer_b2.call_async(2, HEARTBEAT, &(), Duration::from_secs(2)),
            )
            .await
            .expect("peer B heartbeat timed out under congested server")
            .expect("peer B heartbeat starved by congested data peers");
            assert_eq!(hb, HEARTBEAT);
        }

        drop(slow1);
        drop(slow2);
        server_task2.abort();
    }

    #[tokio::test]
    async fn w3e_repro_1a_eight_slow_control_conns_must_not_drop_healthy_vote_reply() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));

        let mut slow_conns = Vec::with_capacity(8);
        let status_payload = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
        assert_eq!(status_payload.len(), 65_536);

        for _ in 0..8 {
            let conn = Conn::new(&server);
            for stream in 1..=2u32 {
                let cancel = StreamCancel::new();
                let (tx, _rx) = oneshot::channel();
                conn.running.lock().insert(
                    stream,
                    Running {
                        _cancel: tx,
                        stream_cancel: Arc::clone(&cancel),
                    },
                );
                conn.finish(stream, STATUS, &cancel, Some(Ok(status_payload.clone())))
                    .await;
            }
            slow_conns.push(conn);
        }

        // Healthy connection B has zero local load and an idle writable outbox.
        let conn_b = Conn::new(&server);
        let cancel_b = StreamCancel::new();
        let (tx_b, _rx_b) = oneshot::channel();
        conn_b.running.lock().insert(
            1,
            Running {
                _cancel: tx_b,
                stream_cancel: Arc::clone(&cancel_b),
            },
        );
        let vote_payload = Bytes::from(reply(Ok(true)).unwrap());
        conn_b
            .finish(1, VOTE, &cancel_b, Some(Ok(vote_payload)))
            .await;

        assert!(
            !conn_b.outbound.is_closed(),
            "healthy connection B must not be closed when slow connections saturate control budget"
        );
        let delivered = conn_b.outbound.try_recv_test_reply();
        assert!(
            delivered.is_some(),
            "counterexample 1A: healthy connection B VOTE terminal reply was silently dropped"
        );
        let (stream_id, body) = delivered.unwrap();
        assert_eq!(stream_id, 1);
        assert!(decode_reply::<bool>(body.as_ref()).unwrap());

        conn_b.outbound.close(false);
        for conn in slow_conns {
            conn.outbound.close(false);
        }
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_repro_1b_251_slow_busy_conns_must_not_drop_healthy_busy_or_vote() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));

        assert_eq!(error_reply(BUSY.into()).len(), 33);
        let mut slow_conns = Vec::with_capacity(251);
        for idx in 0..251usize {
            let conn = Conn::new(&server);
            let count = if idx < 250 { 127u32 } else { 25u32 };
            for stream in 1..=count {
                conn.reply_error(stream, BUSY.into());
            }
            slow_conns.push(conn);
        }

        // Healthy connection B must still deliver both BUSY rejections and small Raft VOTE replies.
        let conn_b = Conn::new(&server);
        conn_b.reply_error(1, BUSY.into());
        assert!(
            !conn_b.outbound.is_closed(),
            "healthy connection B must not be closed by 251 slow BUSY connections"
        );
        let busy_delivered = conn_b.outbound.try_recv_test_reply();
        assert!(
            busy_delivered.is_some(),
            "counterexample 1B: healthy connection B BUSY rejection was silently dropped"
        );
        let (busy_stream, busy_body) = busy_delivered.unwrap();
        assert_eq!(busy_stream, 1);
        assert!(decode_reply::<()>(busy_body.as_ref())
            .unwrap_err()
            .to_string()
            .contains(BUSY));

        let cancel_b = StreamCancel::new();
        let (tx_b, _rx_b) = oneshot::channel();
        conn_b.running.lock().insert(
            2,
            Running {
                _cancel: tx_b,
                stream_cancel: Arc::clone(&cancel_b),
            },
        );
        conn_b
            .finish(
                2,
                VOTE,
                &cancel_b,
                Some(Ok(Bytes::from(reply(Ok(true)).unwrap()))),
            )
            .await;
        assert!(!conn_b.outbound.is_closed());
        let vote_delivered = conn_b.outbound.try_recv_test_reply();
        assert!(
            vote_delivered.is_some(),
            "counterexample 1B: healthy connection B VOTE terminal reply was silently dropped"
        );
        let (vote_stream, vote_body) = vote_delivered.unwrap();
        assert_eq!(vote_stream, 2);
        assert!(decode_reply::<bool>(vote_body.as_ref()).unwrap());

        conn_b.outbound.close(false);
        for conn in slow_conns {
            conn.outbound.close(false);
        }
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_slow_control_saturation_delivers_healthy_64k_status_vote_and_busy() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));

        let status_payload = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
        let mut slow_conns = Vec::with_capacity(8);
        for _ in 0..8 {
            let conn = Conn::new(&server);
            for stream in 1..=2u32 {
                let cancel = StreamCancel::new();
                let (tx, _rx) = oneshot::channel();
                conn.running.lock().insert(
                    stream,
                    Running {
                        _cancel: tx,
                        stream_cancel: Arc::clone(&cancel),
                    },
                );
                conn.finish(stream, STATUS, &cancel, Some(Ok(status_payload.clone())))
                    .await;
            }
            assert_eq!(conn.outbound.conn_ctrl_used(), CONN_CONTROL_OUTBOUND_BYTES);
            slow_conns.push(conn);
        }
        assert_eq!(
            server.control_outbound_bytes.load(Ordering::Acquire),
            8 * CONN_CONTROL_OUTBOUND_BYTES
        );

        let conn_b = Conn::new(&server);

        // Healthy B independently delivers 64 KiB STATUS, VOTE, and BUSY with zero
        // cross-connection eviction or interference.
        let cancel_s = StreamCancel::new();
        let (tx_s, _rx_s) = oneshot::channel();
        conn_b.running.lock().insert(
            1,
            Running {
                _cancel: tx_s,
                stream_cancel: Arc::clone(&cancel_s),
            },
        );
        conn_b
            .finish(1, STATUS, &cancel_s, Some(Ok(status_payload)))
            .await;

        let cancel_v = StreamCancel::new();
        let (tx_v, _rx_v) = oneshot::channel();
        conn_b.running.lock().insert(
            2,
            Running {
                _cancel: tx_v,
                stream_cancel: Arc::clone(&cancel_v),
            },
        );
        conn_b
            .finish(
                2,
                VOTE,
                &cancel_v,
                Some(Ok(Bytes::from(reply(Ok(true)).unwrap()))),
            )
            .await;
        conn_b.reply_error(3, BUSY.into());

        assert!(!conn_b.outbound.is_closed());
        for (i, c) in slow_conns.iter().enumerate() {
            assert!(
                !c.outbound.is_closed(),
                "slow conn {i} must not be cross-evicted by another connection"
            );
        }

        let mut received = HashMap::new();
        while let Some((s, b)) = conn_b.outbound.try_recv_test_reply() {
            received.insert(s, b);
        }
        assert_eq!(
            received.get(&1).map(Bytes::len),
            Some(SMALL_CONTROL_REPLY_MAX)
        );
        assert!(decode_reply::<bool>(received.get(&2).unwrap().as_ref()).unwrap());
        assert!(decode_reply::<()>(received.get(&3).unwrap().as_ref())
            .unwrap_err()
            .to_string()
            .contains(BUSY));

        conn_b.outbound.close(false);
        for conn in slow_conns {
            conn.outbound.close(false);
        }
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_active_healthy_writers_never_block_or_interfere_with_healthy_conn_control_replies()
    {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));

        // 16 healthy active writers each hold one 64 KiB STATUS in an active in-flight
        // write batch (1 MiB total across the 16 connections).
        let status_payload = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
        let mut active_conns = Vec::with_capacity(16);
        let mut in_flight_batches = Vec::with_capacity(16);
        for _ in 0..16 {
            let conn = Conn::new(&server);
            assert!(matches!(
                conn.outbound
                    .try_push_reply(1, status_payload.clone(), true),
                PushOutcome::Pushed
            ));
            let mut batch = Vec::new();
            let done = conn.outbound.fill_batch(&mut batch).unwrap();
            assert!(!batch.is_empty());
            in_flight_batches.push(done);
            active_conns.push(conn);
        }
        assert_eq!(
            server.control_outbound_bytes.load(Ordering::Acquire),
            16 * SMALL_CONTROL_REPLY_MAX
        );

        let conn_b = Conn::new(&server);

        // VOTE, BUSY, and a full 64 KiB STATUS on healthy B all succeed intact from B's
        // independent 128 KiB control quota without interfering with the 16 active writers.
        let cancel_v = StreamCancel::new();
        let (tx_v, _rx_v) = oneshot::channel();
        conn_b.running.lock().insert(
            1,
            Running {
                _cancel: tx_v,
                stream_cancel: Arc::clone(&cancel_v),
            },
        );
        conn_b
            .finish(
                1,
                VOTE,
                &cancel_v,
                Some(Ok(Bytes::from(reply(Ok(true)).unwrap()))),
            )
            .await;
        conn_b.reply_error(2, BUSY.into());

        let cancel_s = StreamCancel::new();
        let (tx_s, _rx_s) = oneshot::channel();
        conn_b.running.lock().insert(
            3,
            Running {
                _cancel: tx_s,
                stream_cancel: Arc::clone(&cancel_s),
            },
        );
        conn_b
            .finish(3, STATUS, &cancel_s, Some(Ok(status_payload)))
            .await;

        assert!(
            !conn_b.outbound.is_closed(),
            "healthy conn B must stay open with its own independent 128 KiB control quota"
        );
        for (i, c) in active_conns.iter().enumerate() {
            assert!(
                !c.outbound.is_closed(),
                "healthy active writer {i} must not be closed"
            );
        }

        let mut received = HashMap::new();
        while let Some((s, b)) = conn_b.outbound.try_recv_test_reply() {
            received.insert(s, b);
        }
        assert!(decode_reply::<bool>(received.get(&1).unwrap().as_ref()).unwrap());
        assert!(decode_reply::<()>(received.get(&2).unwrap().as_ref())
            .unwrap_err()
            .to_string()
            .contains(BUSY));
        assert_eq!(
            received.get(&3).map(Bytes::len),
            Some(SMALL_CONTROL_REPLY_MAX)
        );

        drop(in_flight_batches);
        conn_b.outbound.close(false);
        for c in active_conns {
            c.outbound.close(false);
        }
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_local_control_overload_closes_slow_conn_and_releases_permits() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));

        // 1. When a reply exceeds remaining local control bytes but local headroom
        //    can still fit a bounded <= 1024 B BUSY, deliver BUSY and keep conn open.
        let partial = Conn::new(&server);
        let status_payload = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
        let medium_vote = Bytes::from(ok_json_payload(32 << 10));
        for (stream, method, payload) in [
            (1u32, STATUS, status_payload.clone()),
            (2u32, VOTE, medium_vote),
            (3u32, STATUS, status_payload.clone()),
        ] {
            let cancel = StreamCancel::new();
            let (tx, _rx) = oneshot::channel();
            partial.running.lock().insert(
                stream,
                Running {
                    _cancel: tx,
                    stream_cancel: Arc::clone(&cancel),
                },
            );
            partial
                .finish(stream, method, &cancel, Some(Ok(payload)))
                .await;
        }
        assert!(
            !partial.outbound.is_closed(),
            "connection with 32 KiB local headroom should deliver bounded BUSY without closing"
        );
        let mut partial_received = HashMap::new();
        while let Some((s, b)) = partial.outbound.try_recv_test_reply() {
            partial_received.insert(s, b);
        }
        assert_eq!(
            partial_received.get(&1).map(Bytes::len),
            Some(SMALL_CONTROL_REPLY_MAX)
        );
        assert_eq!(partial_received.get(&2).map(Bytes::len), Some(32 << 10));
        let busy_body = partial_received
            .get(&3)
            .expect("stream 3 must deliver bounded BUSY when local headroom exists");
        assert!(busy_body.len() <= MAX_ERROR_REPLY_BYTES);
        assert!(decode_reply::<()>(busy_body.as_ref())
            .unwrap_err()
            .to_string()
            .contains(BUSY));
        partial.outbound.close(false);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);

        // 2. Strict per-conn 128 KiB control hard cap (no 128+4=132 KiB ambiguity):
        //    once 2 * 64 KiB = 128 KiB is held, zero headroom remains, so even a
        //    small BUSY or a 3rd STATUS closes this overloaded connection immediately.
        let slow_bytes = Conn::new(&server);
        for stream in 1..=2u32 {
            let cancel = StreamCancel::new();
            let (tx, _rx) = oneshot::channel();
            slow_bytes.running.lock().insert(
                stream,
                Running {
                    _cancel: tx,
                    stream_cancel: Arc::clone(&cancel),
                },
            );
            slow_bytes
                .finish(stream, STATUS, &cancel, Some(Ok(status_payload.clone())))
                .await;
        }
        assert!(!slow_bytes.outbound.is_closed());
        assert_eq!(
            slow_bytes.outbound.conn_ctrl_used(),
            CONN_CONTROL_OUTBOUND_BYTES
        );
        slow_bytes.reply_error(3, BUSY.into());
        assert!(slow_bytes.outbound.is_closed());
        assert!(slow_bytes.outbound.is_overloaded_closed());
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);

        let slow_status3 = Conn::new(&server);
        for stream in 1..=3u32 {
            let cancel = StreamCancel::new();
            let (tx, _rx) = oneshot::channel();
            slow_status3.running.lock().insert(
                stream,
                Running {
                    _cancel: tx,
                    stream_cancel: Arc::clone(&cancel),
                },
            );
            slow_status3
                .finish(stream, STATUS, &cancel, Some(Ok(status_payload.clone())))
                .await;
        }
        assert!(slow_status3.outbound.is_closed());
        assert!(slow_status3.outbound.is_overloaded_closed());
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);

        // 3. Exceeding per-conn 128 queued control/error messages closes this slow connection
        //    on both `reply_error` and `finish` paths and releases all permits.
        let slow_msgs = Conn::new(&server);
        for stream in 1..=(CONN_CONTROL_OUTBOUND_MESSAGES as u32) {
            slow_msgs.reply_error(stream, BUSY.into());
        }
        assert!(!slow_msgs.outbound.is_closed());
        slow_msgs.reply_error((CONN_CONTROL_OUTBOUND_MESSAGES as u32) + 1, BUSY.into());
        assert!(slow_msgs.outbound.is_closed());
        assert!(slow_msgs.outbound.is_overloaded_closed());
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);

        let slow_finish_msgs = Conn::new(&server);
        for stream in 1..=(CONN_CONTROL_OUTBOUND_MESSAGES as u32) {
            slow_finish_msgs.reply_error(stream, BUSY.into());
        }
        assert!(!slow_finish_msgs.outbound.is_closed());
        let cancel_129 = StreamCancel::new();
        let (tx_129, _rx_129) = oneshot::channel();
        let stream_129 = (CONN_CONTROL_OUTBOUND_MESSAGES as u32) + 1;
        slow_finish_msgs.running.lock().insert(
            stream_129,
            Running {
                _cancel: tx_129,
                stream_cancel: Arc::clone(&cancel_129),
            },
        );
        slow_finish_msgs
            .finish(
                stream_129,
                VOTE,
                &cancel_129,
                Some(Ok(Bytes::from(reply(Ok(true)).unwrap()))),
            )
            .await;
        assert!(slow_finish_msgs.outbound.is_closed());
        assert!(slow_finish_msgs.outbound.is_overloaded_closed());
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);

        // 4. Server-wide CAS safety guard caps total control bytes at
        //    `MAX_OPEN_SOCKETS * CONN_CONTROL_OUTBOUND_BYTES` (64 MiB) even for
        //    synthetic callers that bypass the `MAX_OPEN_SOCKETS` semaphore.
        let mut full_conns = Vec::with_capacity(MAX_OPEN_SOCKETS);
        for _ in 0..MAX_OPEN_SOCKETS {
            let conn = Conn::new(&server);
            for stream in 1..=2u32 {
                assert!(matches!(
                    conn.outbound
                        .try_push_reply(stream, status_payload.clone(), true),
                    PushOutcome::Pushed
                ));
            }
            full_conns.push(conn);
        }
        assert_eq!(
            server.control_outbound_bytes.load(Ordering::Acquire),
            SERVER_CONTROL_OUTBOUND_BYTES
        );
        let extra = Conn::new(&server);
        extra.reply_error(1, BUSY.into());
        assert!(extra.outbound.is_closed());
        assert!(extra.outbound.is_overloaded_closed());
        assert_eq!(
            server.control_outbound_bytes.load(Ordering::Acquire),
            SERVER_CONTROL_OUTBOUND_BYTES
        );
        for conn in full_conns {
            conn.outbound.close(false);
        }
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_legal_32mib_response_succeeds_under_default_budget_and_drains_to_zero() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            LIMITS,
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        let size = 32 << 20;
        let payload = Bytes::from(ok_json_payload(size));

        let cancel = StreamCancel::new();
        let (tx, _rx) = oneshot::channel();
        conn.running.lock().insert(
            1,
            Running {
                _cancel: tx,
                stream_cancel: Arc::clone(&cancel),
            },
        );
        conn.finish(1, READ, &cancel, Some(Ok(payload))).await;
        assert!(!conn.outbound.is_closed());
        assert_eq!(conn.outbound.conn_data_used(), size);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), size);

        // Stream the full 32 MiB reply through `write_server_frames` and read it back.
        let (mut client_rd, server_wr) = tokio::io::duplex(256 << 10);
        let writer = tokio::spawn(write_server_frames(
            server_wr,
            Arc::clone(&conn.outbound),
            Duration::from_secs(5),
        ));

        let mut received = 0usize;
        timeout(Duration::from_secs(5), async {
            let (stream, kind, len) = read_header(&mut client_rd).await.unwrap();
            assert_eq!(stream, 1);
            assert_eq!(kind, KIND_REPLY);
            let total = client_rd.read_u32().await.unwrap() as usize;
            assert_eq!(total, size);
            let first = len - REPLY_PREFIX_LEN;
            let mut sink = vec![0u8; CHUNK];
            client_rd.read_exact(&mut sink[..first]).await.unwrap();
            received += first;
            while received < total {
                let (s, k, l) = read_header(&mut client_rd).await.unwrap();
                assert_eq!(s, 1);
                assert_eq!(k, KIND_DATA);
                client_rd.read_exact(&mut sink[..l]).await.unwrap();
                received += l;
            }
        })
        .await
        .expect("32 MiB reply did not stream to completion");
        assert_eq!(received, size);

        timeout(Duration::from_secs(1), async {
            while server.outbound_bytes.load(Ordering::Acquire) > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("32 MiB outbound bytes did not drain to zero");
        conn.outbound.close(false);
        let _ = writer.await;
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_stalled_writer_aborts_immediately_on_close_and_releases_permits() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                write_timeout: Duration::from_secs(10),
                ..LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let conn = Conn::new(&server);
        let status_payload = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
        assert!(matches!(
            conn.outbound.try_push_reply(1, status_payload, true),
            PushOutcome::Pushed
        ));

        // 4 KiB duplex buffer with paused reader guarantees `wr.write_all` blocks mid-batch.
        let (_paused_rd, server_wr) = tokio::io::duplex(4 << 10);
        let stalled = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(tokio::sync::Notify::new());
        let observed = ObservedDuplex {
            inner: server_wr,
            stalled: Arc::clone(&stalled),
            notify: Arc::clone(&notify),
        };
        let writer = tokio::spawn(write_server_frames(
            observed,
            Arc::clone(&conn.outbound),
            Duration::from_secs(10),
        ));

        // Wait until writer enters stalled `write_all`.
        timeout(Duration::from_millis(500), async {
            loop {
                let wake = notify.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                if stalled.load(Ordering::Acquire) {
                    break;
                }
                wake.await;
            }
        })
        .await
        .expect("writer did not enter stalled write_all");
        assert_eq!(conn.outbound.state.lock().queued_ctrl_messages, 0);
        assert_eq!(
            server.control_outbound_bytes.load(Ordering::Acquire),
            SMALL_CONTROL_REPLY_MAX
        );

        // Closing the stalled connection must abort `write_all` promptly (well before
        // the 10s write_timeout) via `wake_closed` and release all held permits to zero.
        conn.outbound.close(true);
        let write_res = timeout(Duration::from_millis(500), writer)
            .await
            .expect("stalled writer did not exit promptly on close(true)")
            .unwrap();
        assert_eq!(write_res.unwrap_err().kind(), io::ErrorKind::WriteZero);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn w3e_concurrent_outbound_raii_stress_preserves_global_bounds_and_zeros_all_counters() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                conn_outbound_bytes: 512 << 10,
                server_outbound_bytes: 2 << 20,
                conn_outbound_messages: 8,
                write_timeout: Duration::from_millis(200),
                ..LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));

        let mut tasks = Vec::new();
        for worker in 0..32u32 {
            let server_c = Arc::clone(&server);
            tasks.push(tokio::spawn(async move {
                let conn = Conn::new(&server_c);
                let data_chunk = Bytes::from(ok_json_payload(128 << 10));
                let status_chunk = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
                let vote_chunk = Bytes::from(reply(Ok(true)).unwrap());

                for step in 1..=16u32 {
                    let stream = worker * 100 + step;
                    match (worker + step) % 4 {
                        0 => {
                            let cancel = StreamCancel::new();
                            let (tx, _rx) = oneshot::channel();
                            conn.running.lock().insert(
                                stream,
                                Running {
                                    _cancel: tx,
                                    stream_cancel: Arc::clone(&cancel),
                                },
                            );
                            conn.finish(stream, READ, &cancel, Some(Ok(data_chunk.clone())))
                                .await;
                        }
                        1 => {
                            let cancel = StreamCancel::new();
                            let (tx, _rx) = oneshot::channel();
                            conn.running.lock().insert(
                                stream,
                                Running {
                                    _cancel: tx,
                                    stream_cancel: Arc::clone(&cancel),
                                },
                            );
                            conn.finish(stream, STATUS, &cancel, Some(Ok(status_chunk.clone())))
                                .await;
                        }
                        2 => {
                            let cancel = StreamCancel::new();
                            let (tx, _rx) = oneshot::channel();
                            conn.running.lock().insert(
                                stream,
                                Running {
                                    _cancel: tx,
                                    stream_cancel: Arc::clone(&cancel),
                                },
                            );
                            conn.finish(stream, VOTE, &cancel, Some(Ok(vote_chunk.clone())))
                                .await;
                        }
                        _ => conn.reply_error(stream, BUSY.into()),
                    }

                    // Per-connection and server-wide hard bounds must hold at every instant.
                    assert!(conn.outbound.conn_data_used() <= server_c.conn_outbound_bytes);
                    assert!(
                        server_c.outbound_bytes.load(Ordering::Acquire)
                            <= server_c.server_outbound_bytes
                    );
                    assert!(conn.outbound.conn_ctrl_used() <= CONN_CONTROL_OUTBOUND_BYTES);
                    assert!(
                        server_c.control_outbound_bytes.load(Ordering::Acquire)
                            <= SERVER_CONTROL_OUTBOUND_BYTES
                    );

                    if step % 3 == 0 {
                        conn.outbound.cancel_unsent_reply(stream);
                    }
                    if worker % 2 == 0 {
                        let _ = conn.outbound.try_recv_test_reply();
                    }
                }
                conn.outbound.close(false);
            }));
        }

        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    struct ObservedDuplex {
        inner: tokio::io::DuplexStream,
        stalled: Arc<AtomicBool>,
        notify: Arc<tokio::sync::Notify>,
    }

    impl AsyncWrite for ObservedDuplex {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
            if poll.is_pending() && !self.stalled.swap(true, Ordering::AcqRel) {
                self.notify.notify_waiters();
            }
            poll
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    #[tokio::test]
    async fn w3e_repro_2a_concurrent_control_replies_on_healthy_conn_survive_saturated_writers() {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                write_timeout: Duration::from_secs(10),
                ..LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));

        // 16 active healthy writers each hold a 64 KiB STATUS reply in flight inside
        // `write_server_frames`/`write_all` (1 MiB total across the 16 connections).
        let status_payload = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
        let mut active_conns = Vec::with_capacity(16);
        let mut paused_readers = Vec::with_capacity(16);
        let mut writers = Vec::with_capacity(16);
        for _ in 0..16 {
            let conn = Conn::new(&server);
            assert!(matches!(
                conn.outbound
                    .try_push_reply(1, status_payload.clone(), true),
                PushOutcome::Pushed
            ));
            let (paused_rd, server_wr) = tokio::io::duplex(4 << 10);
            let stalled = Arc::new(AtomicBool::new(false));
            let notify = Arc::new(tokio::sync::Notify::new());
            let observed = ObservedDuplex {
                inner: server_wr,
                stalled: Arc::clone(&stalled),
                notify: Arc::clone(&notify),
            };
            let writer = tokio::spawn(write_server_frames(
                observed,
                Arc::clone(&conn.outbound),
                Duration::from_secs(10),
            ));
            timeout(Duration::from_secs(2), async {
                loop {
                    let wake = notify.notified();
                    tokio::pin!(wake);
                    wake.as_mut().enable();
                    if stalled.load(Ordering::Acquire) {
                        break;
                    }
                    wake.await;
                }
            })
            .await
            .expect("active writer did not enter write_all");
            assert_eq!(conn.outbound.state.lock().queued_ctrl_messages, 0);
            assert_eq!(conn.outbound.conn_ctrl_used(), SMALL_CONTROL_REPLY_MAX);
            paused_readers.push(paused_rd);
            writers.push(writer);
            active_conns.push(conn);
        }

        // Healthy connection B concurrently completes Stream 1 (3072 B control reply)
        // and Stream 2 (2048 B control reply). B must remain open and deliver both.
        let conn_b = Conn::new(&server);
        let cancel_1 = StreamCancel::new();
        let (tx_1, _rx_1) = oneshot::channel();
        let cancel_2 = StreamCancel::new();
        let (tx_2, _rx_2) = oneshot::channel();
        {
            let mut running = conn_b.running.lock();
            running.insert(
                1,
                Running {
                    _cancel: tx_1,
                    stream_cancel: Arc::clone(&cancel_1),
                },
            );
            running.insert(
                2,
                Running {
                    _cancel: tx_2,
                    stream_cancel: Arc::clone(&cancel_2),
                },
            );
        }
        let body_1 = Bytes::from(ok_json_payload(3072));
        let body_2 = Bytes::from(ok_json_payload(2048));
        tokio::join!(
            conn_b.finish(1, VOTE, &cancel_1, Some(Ok(body_1))),
            conn_b.finish(2, VOTE, &cancel_2, Some(Ok(body_2))),
        );

        assert!(
            !conn_b.outbound.is_closed(),
            "counterexample 2A: healthy connection B was closed while finishing 3072 B + 2048 B control replies"
        );
        let mut received = HashMap::new();
        while let Some((s, b)) = conn_b.outbound.try_recv_test_reply() {
            received.insert(s, b);
        }
        assert_eq!(
            received.get(&1).map(Bytes::len),
            Some(3072),
            "counterexample 2A: stream 1 (3072 B) must be delivered"
        );
        assert_eq!(
            received.get(&2).map(Bytes::len),
            Some(2048),
            "counterexample 2A: stream 2 (2048 B) must be delivered"
        );
        for (i, c) in active_conns.iter().enumerate() {
            assert!(
                !c.outbound.is_closed(),
                "active healthy writer {i} must not be closed"
            );
        }

        conn_b.outbound.close(false);
        for c in &active_conns {
            c.outbound.close(false);
        }
        for w in writers {
            let _ = timeout(Duration::from_secs(1), w)
                .await
                .expect("writer did not exit on close");
        }
        drop(paused_readers);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn w3e_repro_2b_eight_stalled_writers_never_interfere_with_healthy_conn_control_replies()
    {
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                write_timeout: Duration::from_secs(10),
                ..LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));

        // 8 slow connections run `write_server_frames` and stall inside `wr.write_all(&batch)`
        // with 128 KiB (2 * 64 KiB STATUS) in flight and 0 queued control messages each.
        let status_payload = Bytes::from(ok_json_payload(SMALL_CONTROL_REPLY_MAX));
        let mut slow_conns = Vec::with_capacity(8);
        let mut paused_readers = Vec::with_capacity(8);
        let mut writers = Vec::with_capacity(8);
        for _ in 0..8 {
            let conn = Conn::new(&server);
            for stream in 1..=2u32 {
                assert!(matches!(
                    conn.outbound
                        .try_push_reply(stream, status_payload.clone(), true),
                    PushOutcome::Pushed
                ));
            }
            let (paused_rd, server_wr) = tokio::io::duplex(4 << 10);
            let stalled = Arc::new(AtomicBool::new(false));
            let notify = Arc::new(tokio::sync::Notify::new());
            let observed = ObservedDuplex {
                inner: server_wr,
                stalled: Arc::clone(&stalled),
                notify: Arc::clone(&notify),
            };
            let writer = tokio::spawn(write_server_frames(
                observed,
                Arc::clone(&conn.outbound),
                Duration::from_secs(10),
            ));
            timeout(Duration::from_secs(2), async {
                loop {
                    let wake = notify.notified();
                    tokio::pin!(wake);
                    wake.as_mut().enable();
                    if stalled.load(Ordering::Acquire) {
                        break;
                    }
                    wake.await;
                }
            })
            .await
            .expect("slow writer did not enter stalled write_all");
            assert_eq!(conn.outbound.state.lock().queued_ctrl_messages, 0);
            assert_eq!(conn.outbound.conn_ctrl_used(), 2 * SMALL_CONTROL_REPLY_MAX);
            paused_readers.push(paused_rd);
            writers.push(writer);
            slow_conns.push(conn);
        }

        // Healthy connection B concurrently sends 64 KiB STATUS, 3072 B + 2048 B VOTE, and BUSY.
        // All four replies must be delivered intact with zero cross-connection interference.
        let conn_b = Conn::new(&server);
        let cancel_status = StreamCancel::new();
        let (tx_status, _rx_status) = oneshot::channel();
        let cancel_v1 = StreamCancel::new();
        let (tx_v1, _rx_v1) = oneshot::channel();
        let cancel_v2 = StreamCancel::new();
        let (tx_v2, _rx_v2) = oneshot::channel();
        {
            let mut running = conn_b.running.lock();
            running.insert(
                1,
                Running {
                    _cancel: tx_status,
                    stream_cancel: Arc::clone(&cancel_status),
                },
            );
            running.insert(
                2,
                Running {
                    _cancel: tx_v1,
                    stream_cancel: Arc::clone(&cancel_v1),
                },
            );
            running.insert(
                3,
                Running {
                    _cancel: tx_v2,
                    stream_cancel: Arc::clone(&cancel_v2),
                },
            );
        }
        let vote_3072 = Bytes::from(ok_json_payload(3072));
        let vote_2048 = Bytes::from(ok_json_payload(2048));
        tokio::join!(
            conn_b.finish(1, STATUS, &cancel_status, Some(Ok(status_payload))),
            conn_b.finish(2, VOTE, &cancel_v1, Some(Ok(vote_3072))),
            conn_b.finish(3, VOTE, &cancel_v2, Some(Ok(vote_2048))),
            async {
                conn_b.reply_error(4, BUSY.into());
            },
        );

        assert!(
            !conn_b.outbound.is_closed(),
            "counterexample 2B: healthy connection B must not be closed"
        );
        let mut received = HashMap::new();
        while let Some((s, b)) = conn_b.outbound.try_recv_test_reply() {
            received.insert(s, b);
        }
        assert_eq!(
            received.get(&1).map(Bytes::len),
            Some(SMALL_CONTROL_REPLY_MAX),
            "counterexample 2B: healthy 64 KiB STATUS must be delivered intact"
        );
        assert_eq!(
            received.get(&2).map(Bytes::len),
            Some(3072),
            "counterexample 2B: healthy 3072 B VOTE must be delivered intact"
        );
        assert_eq!(
            received.get(&3).map(Bytes::len),
            Some(2048),
            "counterexample 2B: healthy 2048 B VOTE must be delivered intact"
        );
        assert!(
            decode_reply::<()>(
                received
                    .get(&4)
                    .expect("counterexample 2B: healthy BUSY must be delivered")
                    .as_ref()
            )
            .unwrap_err()
            .to_string()
            .contains(BUSY),
            "counterexample 2B: stream 4 must be a BUSY error reply"
        );
        for (i, c) in slow_conns.iter().enumerate() {
            assert!(
                !c.outbound.is_closed(),
                "counterexample 2B: zero cross-connection eviction expected for slow conn {i}"
            );
        }

        conn_b.outbound.close(false);
        for c in &slow_conns {
            c.outbound.close(false);
        }
        for w in writers {
            let _ = timeout(Duration::from_secs(1), w)
                .await
                .expect("slow writer did not exit promptly on close");
        }
        drop(paused_readers);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn w3e_backfill_outbound_cap_invariant() {
        let conn_cap = std::hint::black_box(CONN_BACKFILL_OUTBOUND_BYTES);
        let server_cap = std::hint::black_box(SERVER_BACKFILL_OUTBOUND_BYTES);
        assert!(reply_limit(BACKFILL) <= conn_cap);
        assert!(conn_cap <= server_cap);
        assert_eq!(conn_cap, MAX_BODY);
        assert_eq!(server_cap, BACKFILL_SLOTS * MAX_BODY);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn w3e_backfill_large_page_succeeds_under_budgeted_server_and_stays_bounded() {
        // Phase 1: End-to-end serve_budgeted(query_bytes = 8 MiB -> Data cap 2 MiB / 4 MiB).
        // BACKFILL pages of 40 MiB and 96 MiB - 8 B must succeed, while oversized READ (> 2 MiB)
        // remains rejected under Data's hard cap and healthy READ / HEARTBEAT stay unaffected.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr), (3, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
        let peer_a = PeerRpc::for_test(1, Arc::clone(&peers));
        let peer_b = PeerRpc::for_test(3, Arc::clone(&peers));

        let server_task = tokio::spawn(server_rpc.serve_budgeted(
            listener,
            4,
            8 << 20,
            move |_, method, body| async move {
                match method {
                    BACKFILL => {
                        let size: usize = serde_json::from_slice(&body).unwrap();
                        Ok(Bytes::from(vec![0x5Au8; size]))
                    }
                    HEARTBEAT => Ok(Bytes::from(reply(Ok(HEARTBEAT)).unwrap())),
                    READ => {
                        let oversized: bool = serde_json::from_slice(&body).unwrap_or(false);
                        if oversized {
                            Ok(Bytes::from(ok_json_payload(5 << 20)))
                        } else {
                            Ok(Bytes::from(reply(Ok("healthy-read".to_string())).unwrap()))
                        }
                    }
                    _ => Ok(Bytes::from(reply(Ok(method)).unwrap())),
                }
            },
        ));

        for size in [40 << 20, reply_limit(BACKFILL) - 8] {
            let client = peer_a.clone();
            let raw = tokio::task::spawn_blocking(move || {
                client.call_bytes_with_timeout(2, BACKFILL, &size, Duration::from_secs(15))
            })
            .await
            .unwrap()
            .expect("BACKFILL RPC failed at transport layer");
            assert_eq!(
                raw.len(),
                size,
                "BACKFILL {size}-byte page was rejected under serve_budgeted(query_bytes=8MiB): {:?}",
                String::from_utf8_lossy(&raw[..raw.len().min(200)])
            );
            assert_eq!(raw[0], 0x5A);
            assert_eq!(raw[size - 1], 0x5A);
        }

        // Data bucket cap (2 MiB) must remain strictly enforced for oversized READ.
        let read_err = timeout(
            Duration::from_secs(2),
            peer_a.call_async::<_, String>(2, READ, &true, Duration::from_secs(2)),
        )
        .await
        .unwrap()
        .expect_err("oversized 5 MiB READ must still be rejected under 2 MiB Data cap");
        assert!(
            read_err.to_string().contains("outbound budget"),
            "unexpected error for oversized READ: {read_err}"
        );

        let read_ok: String = timeout(
            Duration::from_secs(2),
            peer_b.call_async(2, READ, &false, Duration::from_secs(2)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(read_ok, "healthy-read");
        let hb: u8 = timeout(
            Duration::from_secs(2),
            peer_b.call_async(2, HEARTBEAT, &(), Duration::from_secs(2)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(hb, HEARTBEAT);
        server_task.abort();

        // Phase 2: Direct white-box verification of Backfill per-conn (MAX_BODY) and
        // server-wide (2 * MAX_BODY) hard caps, zero cross-bucket interference with Data
        // and ControlError, KIND_CANCEL eviction, write_timeout drain, and concurrent CAS.
        let handler: Handler =
            Arc::new(|_, _, _| Box::pin(async { Ok(Bytes::from_static(b"ok")) }));
        let server = Arc::new(Server::new(
            handler,
            PeerDirectory::default(),
            Limits {
                conn_outbound_bytes: 2 << 20,
                server_outbound_bytes: 4 << 20,
                conn_outbound_messages: 16,
                write_timeout: Duration::from_millis(120),
                ..TEST_LIMITS
            },
            Arc::new(AtomicU64::new(0)),
        ));
        let full_page = Bytes::from(vec![0xA5u8; MAX_BODY]);
        let small_page = Bytes::from(vec![0x3Cu8; 64 << 10]);

        let register_stream = |conn: &Conn, stream: u32| -> Arc<StreamCancel> {
            let cancel = StreamCancel::new();
            let (tx, _rx) = oneshot::channel();
            conn.running.lock().insert(
                stream,
                Running {
                    _cancel: tx,
                    stream_cancel: Arc::clone(&cancel),
                },
            );
            cancel
        };

        // Two slow BACKFILL connections saturate 100% of server Backfill cap (2 * MAX_BODY).
        let slow_bf1 = Conn::new(&server);
        let slow_bf2 = Conn::new(&server);
        let c1 = register_stream(&slow_bf1, 1);
        slow_bf1
            .finish(1, BACKFILL, &c1, Some(Ok(full_page.clone())))
            .await;
        let c2 = register_stream(&slow_bf2, 1);
        slow_bf2
            .finish(1, BACKFILL, &c2, Some(Ok(full_page.clone())))
            .await;
        assert_eq!(slow_bf1.outbound.conn_backfill_used(), MAX_BODY);
        assert_eq!(slow_bf2.outbound.conn_backfill_used(), MAX_BODY);
        assert_eq!(
            server.backfill_outbound_bytes.load(Ordering::Acquire),
            SERVER_BACKFILL_OUTBOUND_BYTES
        );
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert!(slow_bf1.outbound.is_backfill_overloaded());
        assert!(!slow_bf1.outbound.is_conn_overloaded());
        assert!(!slow_bf1.outbound.is_server_overloaded());

        // Per-conn excess on slow_bf1 and server-wide excess on conn3 must return BUSY via
        // ControlError without exceeding Backfill caps or closing healthy connections.
        let c1_extra = register_stream(&slow_bf1, 2);
        slow_bf1
            .finish(2, BACKFILL, &c1_extra, Some(Ok(small_page.clone())))
            .await;
        let conn3 = Conn::new(&server);
        assert!(conn3.outbound.is_backfill_overloaded());
        let c3_bf = register_stream(&conn3, 1);
        conn3
            .finish(1, BACKFILL, &c3_bf, Some(Ok(small_page.clone())))
            .await;
        assert_eq!(
            server.backfill_outbound_bytes.load(Ordering::Acquire),
            SERVER_BACKFILL_OUTBOUND_BYTES
        );
        assert!(!conn3.outbound.is_closed());
        let (s_err, b_err) = conn3.outbound.try_recv_test_reply().unwrap();
        assert_eq!(s_err, 1);
        assert!(decode_reply::<()>(&b_err)
            .unwrap_err()
            .to_string()
            .contains(BUSY));

        // While Backfill is 100% saturated, healthy READ (Data) and HEARTBEAT/BUSY (ControlError)
        // on conn3 must succeed with zero cross-bucket interference.
        let c3_read = register_stream(&conn3, 2);
        conn3
            .finish(
                2,
                READ,
                &c3_read,
                Some(Ok(Bytes::from(ok_json_payload(1 << 20)))),
            )
            .await;
        let c3_hb = register_stream(&conn3, 3);
        conn3
            .finish(
                3,
                HEARTBEAT,
                &c3_hb,
                Some(Ok(Bytes::from(reply(Ok(HEARTBEAT)).unwrap()))),
            )
            .await;
        conn3.reply_error(4, BUSY.into());
        assert!(!conn3.outbound.is_closed());
        let mut delivered = HashMap::new();
        while let Some((s, b)) = conn3.outbound.try_recv_test_reply() {
            delivered.insert(s, b);
        }
        assert_eq!(delivered.get(&2).map(Bytes::len), Some(1 << 20));
        assert_eq!(
            decode_reply::<u8>(delivered.get(&3).unwrap()).unwrap(),
            HEARTBEAT
        );
        assert!(decode_reply::<()>(delivered.get(&4).unwrap())
            .unwrap_err()
            .to_string()
            .contains(BUSY));

        // KIND_CANCEL eviction immediately releases queued unsent Backfill bytes.
        slow_bf1.outbound.cancel_unsent_reply(1);
        assert_eq!(slow_bf1.outbound.conn_backfill_used(), 0);
        assert_eq!(
            server.backfill_outbound_bytes.load(Ordering::Acquire),
            MAX_BODY
        );

        // Saturate 100% of Data bucket (4 MiB across two connections) and verify healthy
        // BACKFILL on conn3 is NOT blocked by Data overload.
        let data_a = Conn::new(&server);
        let data_b = Conn::new(&server);
        let da_c = register_stream(&data_a, 1);
        data_a
            .finish(
                1,
                READ,
                &da_c,
                Some(Ok(Bytes::from(ok_json_payload(2 << 20)))),
            )
            .await;
        let db_c = register_stream(&data_b, 1);
        data_b
            .finish(
                1,
                READ,
                &db_c,
                Some(Ok(Bytes::from(ok_json_payload(2 << 20)))),
            )
            .await;
        assert!(conn3.outbound.is_server_overloaded());
        assert!(!conn3.outbound.is_backfill_overloaded());
        let c3_bf2 = register_stream(&conn3, 5);
        conn3
            .finish(5, BACKFILL, &c3_bf2, Some(Ok(full_page.clone())))
            .await;
        assert_eq!(conn3.outbound.conn_backfill_used(), MAX_BODY);
        assert_eq!(
            server.backfill_outbound_bytes.load(Ordering::Acquire),
            SERVER_BACKFILL_OUTBOUND_BYTES
        );
        let (s_bf, b_bf) = conn3.outbound.try_recv_test_reply().unwrap();
        assert_eq!(s_bf, 5);
        assert_eq!(b_bf.len(), MAX_BODY);
        drop(b_bf);
        assert_eq!(conn3.outbound.conn_backfill_used(), 0);

        // Stalled BACKFILL writer hits write_timeout and drains backfill counters to 0.
        let (paused_rd, server_wr) = tokio::io::duplex(4 << 10);
        let writer = tokio::spawn(write_server_frames(
            server_wr,
            Arc::clone(&slow_bf2.outbound),
            Duration::from_millis(80),
        ));
        let write_err = timeout(Duration::from_secs(2), writer)
            .await
            .expect("stalled backfill writer did not time out promptly")
            .unwrap()
            .expect_err("stalled backfill writer must fail with TimedOut");
        assert_eq!(write_err.kind(), io::ErrorKind::TimedOut);
        drop(paused_rd);
        assert_eq!(slow_bf2.outbound.conn_backfill_used(), 0);
        assert_eq!(server.backfill_outbound_bytes.load(Ordering::Acquire), 0);

        // Close remaining connections and verify all buckets return to exact zero.
        slow_bf1.outbound.close(false);
        slow_bf2.outbound.close(false);
        conn3.outbound.close(false);
        data_a.outbound.close(false);
        data_b.outbound.close(false);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.backfill_outbound_bytes.load(Ordering::Acquire), 0);

        // Concurrent CAS stress across 16 tasks racing Backfill reservations: never exceeds
        // per-conn (MAX_BODY) or server-wide (2 * MAX_BODY) caps and returns strictly to zero.
        let mut tasks = Vec::new();
        for worker in 0..16u32 {
            let server_c = Arc::clone(&server);
            let page_c = full_page.clone();
            tasks.push(tokio::spawn(async move {
                let conn = Conn::new(&server_c);
                for step in 1..=8u32 {
                    let stream = worker * 32 + step;
                    let cancel = StreamCancel::new();
                    let (tx, _rx) = oneshot::channel();
                    conn.running.lock().insert(
                        stream,
                        Running {
                            _cancel: tx,
                            stream_cancel: Arc::clone(&cancel),
                        },
                    );
                    let payload = if step % 2 == 0 {
                        page_c.clone()
                    } else {
                        page_c.slice(..(MAX_BODY / 2))
                    };
                    conn.finish(stream, BACKFILL, &cancel, Some(Ok(payload)))
                        .await;
                    assert!(conn.outbound.conn_backfill_used() <= CONN_BACKFILL_OUTBOUND_BYTES);
                    assert!(
                        server_c.backfill_outbound_bytes.load(Ordering::Acquire)
                            <= SERVER_BACKFILL_OUTBOUND_BYTES
                    );
                    if step % 3 == 0 {
                        conn.outbound.cancel_unsent_reply(stream);
                    } else {
                        let _ = conn.outbound.try_recv_test_reply();
                    }
                }
                conn.outbound.close(false);
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(server.backfill_outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.outbound_bytes.load(Ordering::Acquire), 0);
        assert_eq!(server.control_outbound_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn q5_phase1b_pipelined_queries_preserve_order_cancel_timeout_backpressure_and_zero_leak()
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1u64, addr), (2u64, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
        let client_rpc = PeerRpc::for_test(1, Arc::clone(&peers));

        let cancelled_on_server = Arc::new(AtomicUsize::new(0));
        let cancelled_seen = Arc::clone(&cancelled_on_server);
        let serve_task = tokio::spawn(server_rpc.serve_budgeted(
            listener,
            8,
            32 << 20,
            move |_peer, _method, body: PeerBody| {
                let cancelled_seen = Arc::clone(&cancelled_seen);
                async move {
                    let req: (u32, u64, usize) = serde_json::from_slice(&body).unwrap();
                    let (id, delay_ms, payload_len) = req;
                    if delay_ms > 0 {
                        if let Some(cancel) = body.cancel() {
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                                _ = cancel.cancelled() => {
                                    cancelled_seen.fetch_add(1, Ordering::Relaxed);
                                    return Err("query cancelled".to_owned());
                                }
                            }
                        } else {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        }
                    }
                    let payload = format!("reply-{id}-{}", "x".repeat(payload_len));
                    reply(Ok(payload))
                        .map(Bytes::from)
                        .map_err(|e| e.to_string())
                }
            },
        ));

        let memory = QueryMemory::new(4 << 20);
        // 1. Out-of-order completion: reverse delays so higher indices finish first;
        //    pipelined output must match serial call_query byte-for-byte in input order.
        let reqs: Vec<(u32, u64, usize)> =
            (0..11u32).map(|i| (i, u64::from(11 - i) * 3, 16)).collect();
        let client_a = client_rpc.clone();
        let mem_a = Arc::clone(&memory);
        let reqs_a = reqs.clone();
        let serial: Vec<Bytes> = tokio::task::spawn_blocking(move || {
            reqs_a
                .iter()
                .map(|r| client_a.call_query(2, READ, r, &mem_a).unwrap())
                .collect()
        })
        .await
        .unwrap();

        let client_b = client_rpc.clone();
        let mem_b = Arc::clone(&memory);
        let reqs_b = reqs.clone();
        let pipelined: Vec<(Instant, Bytes)> = tokio::task::spawn_blocking(move || {
            client_b
                .call_queries_pipelined(2, READ, &reqs_b, &mem_b, None)
                .unwrap()
        })
        .await
        .unwrap();
        let pipelined_bytes: Vec<Bytes> = pipelined.into_iter().map(|(_, b)| b).collect();
        assert_eq!(pipelined_bytes, serial);
        drop(pipelined_bytes);
        drop(serial);
        assert_eq!(client_rpc.read_token_stats(2), (0, 0, 0));
        assert_eq!(memory.used(), 0);
        assert_eq!(client_rpc.links_opened(), 1);

        // 2. Mid-flight cancellation releases all tokens, sends KIND_CANCEL, and leaks 0 memory.
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let cancel_trigger = Arc::clone(&cancel_flag);
        let client_c = client_rpc.clone();
        let mem_c = Arc::clone(&memory);
        let slow_reqs: Vec<(u32, u64, usize)> = (0..8u32).map(|i| (i, 2_000, 16)).collect();
        let cancel_task = tokio::task::spawn_blocking(move || {
            client_c.call_queries_pipelined(2, READ, &slow_reqs, &mem_c, Some(&cancel_flag))
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        cancel_trigger.store(true, Ordering::Relaxed);
        let (_, cancel_err) = cancel_task.await.unwrap().unwrap_err();
        assert_eq!(cancel_err.kind(), io::ErrorKind::Interrupted);
        assert_eq!(client_rpc.read_token_stats(2), (0, 0, 0));
        assert_eq!(memory.used(), 0);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            cancelled_on_server.load(Ordering::Relaxed) >= 1,
            "KIND_CANCEL must reach server handlers"
        );

        // 3. Timeout releases all tokens and memory cleanly.
        let client_t = client_rpc.clone();
        let mem_t = Arc::clone(&memory);
        let timeout_reqs: Vec<(u32, u64, usize)> = (0..6u32).map(|i| (i, 1_000, 16)).collect();
        let (_, timeout_err) = tokio::task::spawn_blocking(move || {
            client_t.call_queries_pipelined_with_timeout(
                2,
                READ,
                &timeout_reqs,
                Duration::from_millis(40),
                &mem_t,
                None,
            )
        })
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(timeout_err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(client_rpc.read_token_stats(2), (0, 0, 0));
        assert_eq!(memory.used(), 0);

        // 4. QueryMemory backpressure returns QUERY_BUSY without leaking tokens or memory.
        let tiny_mem = QueryMemory::new(256);
        let client_m = client_rpc.clone();
        let mem_m = Arc::clone(&tiny_mem);
        let big_reqs: Vec<(u32, u64, usize)> = (0..4u32).map(|i| (i, 0, 1024)).collect();
        let (_, mem_err) = tokio::task::spawn_blocking(move || {
            client_m.call_queries_pipelined(2, READ, &big_reqs, &mem_m, None)
        })
        .await
        .unwrap()
        .unwrap_err();
        assert!(
            mem_err.to_string().contains(QUERY_BUSY),
            "expected QUERY_BUSY, got {mem_err}"
        );
        assert_eq!(client_rpc.read_token_stats(2), (0, 0, 0));
        assert_eq!(tiny_mem.used(), 0);

        serve_task.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn q5_phase1b_shared_link_tokens_cap_concurrent_queries_below_server_reads_zero_busy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1u64, addr), (2u64, addr)]));
        let server_rpc = PeerRpc::for_test(2, Arc::clone(&peers));
        let client_rpc = PeerRpc::for_test(1, Arc::clone(&peers));

        let cur_inflight = Arc::new(AtomicUsize::new(0));
        let peak_inflight = Arc::new(AtomicUsize::new(0));
        let cur_c = Arc::clone(&cur_inflight);
        let peak_c = Arc::clone(&peak_inflight);
        // Exact 4,096 MiB production setting: read_slots=8 -> Server::reads = 24, read_waiters = 0.
        let serve_task = tokio::spawn(server_rpc.serve_budgeted(
            listener,
            8,
            64 << 20,
            move |_peer, _method, body: PeerBody| {
                let cur = Arc::clone(&cur_c);
                let peak = Arc::clone(&peak_c);
                async move {
                    let id: u32 = serde_json::from_slice(&body).unwrap();
                    let n = cur.fetch_add(1, Ordering::AcqRel) + 1;
                    peak.fetch_max(n, Ordering::AcqRel);
                    tokio::time::sleep(Duration::from_millis(8)).await;
                    cur.fetch_sub(1, Ordering::AcqRel);
                    reply(Ok(id)).map(Bytes::from).map_err(|e| e.to_string())
                }
            },
        ));

        let memory = QueryMemory::new(16 << 20);
        // 6 concurrent queries x 11 tablets = 66 requests simultaneously.
        // Without M=16 client tokens, 66 > Server::reads(24) would trigger BUSY.
        let barrier = Arc::new(std::sync::Barrier::new(6));
        let mut handles = Vec::new();
        for q in 0..6u32 {
            let rpc = client_rpc.clone();
            let mem = Arc::clone(&memory);
            let bar = Arc::clone(&barrier);
            handles.push(tokio::task::spawn_blocking(move || {
                let reqs: Vec<u32> = (0..11u32).map(|k| q * 100 + k).collect();
                bar.wait();
                let replies = rpc
                    .call_queries_pipelined(2, READ, &reqs, &mem, None)
                    .expect("shared M=16 tokens must prevent Server::reads BUSY");
                assert_eq!(replies.len(), 11);
                for (k, (_, raw)) in replies.into_iter().enumerate() {
                    let got: u32 = decode_reply(&raw).unwrap();
                    assert_eq!(got, q * 100 + k as u32);
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        let peak = peak_inflight.load(Ordering::Acquire);
        assert!(
            (8..=MAX_PIPELINED_READS_PER_LINK).contains(&peak),
            "expected server peak in-flight in [8, {MAX_PIPELINED_READS_PER_LINK}], got {peak}"
        );
        assert_eq!(client_rpc.read_token_stats(2), (0, 0, 0));
        assert_eq!(memory.used(), 0);
        assert_eq!(client_rpc.links_opened(), 1);
        serve_task.abort();
    }
}

// SPDX-License-Identifier: Apache-2.0
//! Bounded, authenticated RPC on a separate private listener.

use parking_lot::Mutex;
use serde::{de::DeserializeOwned, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream as AsyncStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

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
pub(crate) const REBUILD_CHUNK: u8 = 14;
pub(crate) const REBUILD_CHUNK_BYTES: usize = 1 << 20;
pub(crate) const REBUILD_INSTALLED: u8 = 15;

pub(crate) const METADATA_WRITE: u8 = 28;
pub(crate) const METADATA_READ: u8 = 29;

/// Reserved sender ID for stateless compute/query gateways (`--role=gateway`).
/// Gateways authenticate with the cluster shared peer secret and are restricted
/// strictly to client-coordinator and status RPCs (never Raft or replication).
pub(crate) const GATEWAY_SENDER_ID: u64 = 0;

const MAGIC: &[u8; 8] = b"HWPEER01";
const MAGIC_KEEPALIVE: &[u8; 8] = b"HWPEER02";
// Magic, key, sender, recipient, method, then the four-byte body length.
const REQUEST_PREFIX_LEN: usize = 8 + 32 + 8 + 8 + 1;
const REQUEST_HEADER_LEN: usize = REQUEST_PREFIX_LEN + 4;
const MAX_BODY: usize = 96 << 20;
const MAX_RAFT_BODY: usize = 8 << 20;
const MAX_RATE_RPC_BODY: usize = 8 << 20;
const TIMEOUT: Duration = Duration::from_secs(4);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const DATA_TIMEOUT: Duration = Duration::from_secs(10);
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const POOL_IDLE_LIMIT: Duration = Duration::from_secs(20);
const POOL_MAX_IDLE_PER_PEER: usize = 16;
pub(crate) const PRIMARY_REPLY_WAIT: Duration = Duration::from_secs(12);
const PRIMARY_SERVER_TIMEOUT: Duration = Duration::from_secs(17);
const PRIMARY_CLIENT_TIMEOUT: Duration = Duration::from_secs(18);
const PRIMARY_CONNECTIONS: usize = 64;
const PRIMARY_BODY_BYTES: usize = 192 << 20;
const PRIMARY_DECODERS: usize = 4;
const CONTROL_CONNECTIONS: usize = 64;
const DATA_CONNECTIONS: usize = 64;
const REPLICA_CONCURRENCY: usize = 16;
const READ_CONCURRENCY: usize = 16;
const READ_WAITERS: usize = 16;
const HANDSHAKES: usize = 128;
const MAX_OPEN_SOCKETS: usize = 512;

pub(crate) struct PeerBody {
    bytes: Vec<u8>,
    _credits: Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)>,
}

impl std::ops::Deref for PeerBody {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

struct IdleConn {
    stream: TcpStream,
    stored_at: Instant,
    socket_timeout: Option<Duration>,
}

#[derive(Default)]
struct PeerPool {
    idle: Mutex<BTreeMap<SocketAddr, Vec<IdleConn>>>,
}

impl PeerPool {
    fn checkout(&self, addr: SocketAddr, method: u8) -> Option<(TcpStream, Option<Duration>)> {
        let retryable = is_retryable_on_stale_pool(method);
        loop {
            let conn = {
                let mut idle = self.idle.lock();
                idle.get_mut(&addr)?.pop()
            }?;
            let elapsed = conn.stored_at.elapsed();
            if elapsed >= POOL_IDLE_LIMIT {
                continue;
            }
            if (retryable && elapsed < Duration::from_secs(5)) || is_stream_clean_idle(&conn.stream)
            {
                return Some((conn.stream, conn.socket_timeout));
            }
        }
    }

    fn checkin(&self, addr: SocketAddr, stream: TcpStream, socket_timeout: Option<Duration>) {
        let mut idle = self.idle.lock();
        let entry = idle.entry(addr).or_default();
        if entry.len() < POOL_MAX_IDLE_PER_PEER {
            entry.push(IdleConn {
                stream,
                stored_at: Instant::now(),
                socket_timeout,
            });
        }
    }
}

fn is_stream_clean_idle(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return false;
    }
    let mut probe = [0u8; 1];
    let alive = matches!(
        stream.peek(&mut probe),
        Err(err) if err.kind() == io::ErrorKind::WouldBlock
    );
    let restored = stream.set_nonblocking(false).is_ok();
    alive && restored
}

fn is_known_method(method: u8) -> bool {
    matches!(
        method,
        VOTE..=REBUILD_INSTALLED | METADATA_WRITE | METADATA_READ
    )
}

fn is_control_method(method: u8) -> bool {
    matches!(
        method,
        VOTE | APPEND | SNAPSHOT | ROUTING | ENSURE_ROUTE | HEARTBEAT | STATUS
    )
}

pub(crate) fn is_gateway_method(method: u8) -> bool {
    matches!(
        method,
        ROUTING
            | ENSURE_ROUTE
            | PRIMARY_WRITE
            | READ
            | READ_PARTIAL_RATE
            | VERIFY
            | VERIFY_BATCH
            | METADATA_READ
            | METADATA_WRITE
            | STATUS
    )
}

fn is_retryable_on_stale_pool(method: u8) -> bool {
    matches!(
        method,
        ROUTING | HEARTBEAT | READ | READ_PARTIAL_RATE | VERIFY | VERIFY_BATCH | STATUS
    )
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

#[derive(Clone)]
pub(crate) struct PeerRpc {
    pub id: u64,
    pub peers: Arc<BTreeMap<u64, SocketAddr>>,
    pub secret: [u8; 32],
    pool: Arc<PeerPool>,
}

impl PeerRpc {
    pub(crate) fn new(id: u64, peers: Arc<BTreeMap<u64, SocketAddr>>, secret: [u8; 32]) -> Self {
        Self {
            id,
            peers,
            secret,
            pool: Arc::new(PeerPool::default()),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_id(&self, id: u64) -> Self {
        Self::new(id, Arc::clone(&self.peers), self.secret)
    }

    pub(crate) fn max_body_len(method: u8) -> usize {
        body_limit(method)
    }

    pub(crate) fn encode<Q: Serialize + ?Sized>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
    ) -> io::Result<(SocketAddr, Vec<u8>)> {
        self.encode_json_with_magic(MAGIC, target, method, request)
    }

    fn encode_json_with_magic<Q: Serialize + ?Sized>(
        &self,
        magic: &[u8; 8],
        target: u64,
        method: u8,
        request: &Q,
    ) -> io::Result<(SocketAddr, Vec<u8>)> {
        let addr = self
            .peers
            .get(&target)
            .ok_or_else(|| invalid("unknown peer"))?;
        let mut frame = Vec::from(magic.as_slice());
        frame.extend_from_slice(&self.secret);
        frame.extend_from_slice(&self.id.to_be_bytes());
        frame.extend_from_slice(&target.to_be_bytes());
        frame.push(method);
        frame.extend_from_slice(&[0; 4]);
        let limit = REQUEST_HEADER_LEN + body_limit(method);
        let mut sink = BoundedFrame {
            frame: &mut frame,
            limit,
            oversized: false,
        };
        if let Err(error) = serde_json::to_writer(&mut sink, request) {
            if sink.oversized {
                return Err(io::Error::new(
                    io::ErrorKind::FileTooLarge,
                    "peer request exceeds frame limit",
                ));
            }
            return Err(error.into());
        }
        let len = frame.len() - REQUEST_HEADER_LEN;
        checked_len(len, body_limit(method))?;
        frame[REQUEST_PREFIX_LEN..REQUEST_HEADER_LEN].copy_from_slice(&(len as u32).to_be_bytes());
        Ok((*addr, frame))
    }

    pub(crate) fn encode_raw_with<F>(
        &self,
        target: u64,
        method: u8,
        estimated_payload_len: usize,
        write_payload: F,
    ) -> io::Result<(SocketAddr, Vec<u8>)>
    where
        F: FnOnce(&mut Vec<u8>, usize) -> io::Result<()>,
    {
        let addr = self
            .peers
            .get(&target)
            .ok_or_else(|| invalid("unknown peer"))?;
        let max_body = body_limit(method);
        let cap = REQUEST_HEADER_LEN.saturating_add(estimated_payload_len.min(max_body));
        let mut frame = Vec::with_capacity(cap);
        frame.extend_from_slice(MAGIC_KEEPALIVE);
        frame.extend_from_slice(&self.secret);
        frame.extend_from_slice(&self.id.to_be_bytes());
        frame.extend_from_slice(&target.to_be_bytes());
        frame.push(method);
        frame.extend_from_slice(&[0; 4]);
        write_payload(&mut frame, max_body)?;
        let len = frame.len().saturating_sub(REQUEST_HEADER_LEN);
        if len > max_body {
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "peer request exceeds frame limit",
            ));
        }
        checked_len(len, max_body)?;
        frame[REQUEST_PREFIX_LEN..REQUEST_HEADER_LEN].copy_from_slice(&(len as u32).to_be_bytes());
        Ok((*addr, frame))
    }

    pub(crate) fn encode_raw(
        &self,
        target: u64,
        method: u8,
        payload: &[u8],
    ) -> io::Result<(SocketAddr, Vec<u8>)> {
        self.encode_raw_with(target, method, payload.len(), |frame, limit| {
            if payload.len() > limit {
                return Err(io::Error::new(
                    io::ErrorKind::FileTooLarge,
                    "peer request exceeds frame limit",
                ));
            }
            frame.extend_from_slice(payload);
            Ok(())
        })
    }

    pub fn call<Q: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
    ) -> io::Result<R> {
        let (addr, frame) =
            self.encode_json_with_magic(MAGIC_KEEPALIVE, target, method, request)?;
        self.call_encoded_keepalive(addr, method, &frame)
    }

    pub(crate) fn call_reply_bytes<Q: Serialize + ?Sized>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
    ) -> io::Result<Vec<u8>> {
        let (addr, frame) =
            self.encode_json_with_magic(MAGIC_KEEPALIVE, target, method, request)?;
        self.call_encoded_keepalive_bytes(addr, method, &frame)
    }

    pub(crate) fn call_with_timeout<Q: Serialize + ?Sized, R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        timeout: Duration,
    ) -> io::Result<R> {
        let (addr, frame) = self.encode(target, method, request)?;
        let mut socket = TcpStream::connect_timeout(&addr, timeout)?;
        let _ = socket.set_nodelay(true);
        socket.set_read_timeout(Some(timeout))?;
        socket.set_write_timeout(Some(timeout))?;
        let body = Self::exchange_bytes(&mut socket, method, &frame)?;
        decode_reply(&body)
    }

    #[cfg(test)]
    pub(crate) fn call_raw<R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        payload: &[u8],
    ) -> io::Result<R> {
        let (addr, frame) = self.encode_raw(target, method, payload)?;
        self.call_encoded_keepalive(addr, method, &frame)
    }

    pub(crate) fn call_encoded_keepalive<R: DeserializeOwned>(
        &self,
        addr: SocketAddr,
        method: u8,
        frame: &[u8],
    ) -> io::Result<R> {
        let body = self.call_encoded_keepalive_bytes(addr, method, frame)?;
        decode_reply(&body)
    }

    pub(crate) fn call_encoded_keepalive_bytes(
        &self,
        addr: SocketAddr,
        method: u8,
        frame: &[u8],
    ) -> io::Result<Vec<u8>> {
        if let Some((mut socket, cached_timeout)) = self.pool.checkout(addr, method) {
            match Self::exchange_stream_bytes(&mut socket, method, frame, cached_timeout) {
                Ok((reply, next_timeout)) => {
                    self.pool.checkin(addr, socket, next_timeout);
                    return Ok(reply);
                }
                Err(err)
                    if is_retryable_on_stale_pool(method) && is_connection_closed_err(&err) =>
                {
                    drop(socket);
                }
                Err(err) => return Err(err),
            }
        }
        let mut socket = TcpStream::connect_timeout(&addr, TIMEOUT)?;
        let _ = socket.set_nodelay(true);
        let (reply, next_timeout) = Self::exchange_stream_bytes(&mut socket, method, frame, None)?;
        self.pool.checkin(addr, socket, next_timeout);
        Ok(reply)
    }

    fn exchange_stream_bytes(
        socket: &mut TcpStream,
        method: u8,
        frame: &[u8],
        cached_timeout: Option<Duration>,
    ) -> io::Result<(Vec<u8>, Option<Duration>)> {
        if method == PRIMARY_WRITE {
            let deadline = Instant::now() + PRIMARY_CLIENT_TIMEOUT;
            let body = Self::exchange_bytes(DeadlineSocket { socket, deadline }, method, frame)?;
            return Ok((body, None));
        }
        let target_timeout = if is_control_method(method) {
            TIMEOUT
        } else {
            DATA_TIMEOUT
        };
        if cached_timeout != Some(target_timeout) {
            socket.set_read_timeout(Some(target_timeout))?;
            socket.set_write_timeout(Some(target_timeout))?;
        }
        let body = Self::exchange_bytes(socket, method, frame)?;
        Ok((body, Some(target_timeout)))
    }

    fn exchange_bytes(
        mut socket: impl Read + Write,
        method: u8,
        frame: &[u8],
    ) -> io::Result<Vec<u8>> {
        socket.write_all(frame)?;
        let mut len = [0; 4];
        socket.read_exact(&mut len)?;
        let mut body = vec![0; checked_len(u32::from_be_bytes(len) as usize, reply_limit(method))?];
        socket.read_exact(&mut body)?;
        Ok(body)
    }

    pub async fn call_async<Q: Serialize, R: DeserializeOwned>(
        &self,
        target: u64,
        method: u8,
        request: &Q,
        timeout: Duration,
    ) -> io::Result<R> {
        let (addr, frame) = self.encode(target, method, request)?;
        tokio::time::timeout(timeout, async {
            let mut socket = AsyncStream::connect(addr).await?;
            let _ = socket.set_nodelay(true);
            socket.write_all(&frame).await?;
            let len = socket.read_u32().await?;
            let mut body = vec![0; checked_len(len as usize, MAX_RAFT_BODY)?];
            socket.read_exact(&mut body).await?;
            decode_reply(&body)
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Raft RPC timed out"))?
    }

    pub async fn serve<F, Fut>(self, listener: TcpListener, handle: F)
    where
        F: Fn(u64, u8, PeerBody) -> Fut + Clone + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Vec<u8>, String>> + Send + 'static,
    {
        let open_sockets = Arc::new(Semaphore::new(MAX_OPEN_SOCKETS));
        let control_connections = Arc::new(Semaphore::new(CONTROL_CONNECTIONS));
        let connections = Arc::new(Semaphore::new(DATA_CONNECTIONS));
        let handshakes = Arc::new(Semaphore::new(HANDSHAKES));
        let writes = Arc::new(Semaphore::new(PRIMARY_CONNECTIONS));
        let primary_bytes = Arc::new(Semaphore::new(PRIMARY_BODY_BYTES));
        let primary_decoders = Arc::new(Semaphore::new(PRIMARY_DECODERS));
        let replicas = Arc::new(Semaphore::new(REPLICA_CONCURRENCY));
        let rebuilds = Arc::new(Semaphore::new(1));
        let reads = Arc::new(Semaphore::new(READ_CONCURRENCY));
        let read_waiters = Arc::new(Semaphore::new(READ_WAITERS));
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            while tasks.try_join_next().is_some() {}
            let Ok(open_permit) = open_sockets.clone().acquire_owned().await else {
                break;
            };
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            // Shed excess unauthenticated handshakes after accept so idle TCP connections
            // cannot stall `listener.accept()` for authenticated peers and Raft heartbeats.
            let Ok(handshake) = handshakes.clone().try_acquire_owned() else {
                drop(socket);
                continue;
            };
            let _ = socket.set_nodelay(true);
            let rpc = self.clone();
            let handle = handle.clone();
            let control_connections = control_connections.clone();
            let connections = connections.clone();
            let writes = writes.clone();
            let primary_bytes = primary_bytes.clone();
            let primary_decoders = primary_decoders.clone();
            let replicas = replicas.clone();
            let rebuilds = rebuilds.clone();
            let reads = reads.clone();
            let read_waiters = read_waiters.clone();
            tasks.spawn(async move {
                let _open_permit = open_permit;
                let mut first_handshake = Some(handshake);
                loop {
                    let wait = if first_handshake.is_some() {
                        HANDSHAKE_TIMEOUT
                    } else {
                        IDLE_TIMEOUT
                    };
                    let mut prefix = [0u8; REQUEST_PREFIX_LEN];
                    let read_prefix =
                        tokio::time::timeout(wait, socket.read_exact(&mut prefix)).await;
                    if !matches!(read_prefix, Ok(Ok(_))) {
                        return;
                    }
                    let accepted = tokio::time::Instant::now();
                    let control_by = accepted + TIMEOUT;
                    let data_by = accepted + DATA_TIMEOUT;
                    let keep_alive = if &prefix[..8] == MAGIC {
                        false
                    } else if &prefix[..8] == MAGIC_KEEPALIVE {
                        true
                    } else {
                        return;
                    };
                    let mismatch = rpc
                        .secret
                        .iter()
                        .zip(&prefix[8..40])
                        .fold(0u8, |diff, (a, b)| diff | (a ^ b));
                    if mismatch != 0 {
                        return;
                    }
                    let Ok(sender_bytes) = prefix[40..48].try_into() else {
                        return;
                    };
                    let Ok(target_bytes) = prefix[48..56].try_into() else {
                        return;
                    };
                    let sender = u64::from_be_bytes(sender_bytes);
                    let target = u64::from_be_bytes(target_bytes);
                    let method = prefix[56];
                    if !is_known_method(method) {
                        return;
                    }
                    let sender_allowed = if sender == GATEWAY_SENDER_ID {
                        is_gateway_method(method)
                    } else {
                        rpc.peers.contains_key(&sender)
                    };
                    if target != rpc.id || !sender_allowed {
                        return;
                    }

                    let ok = if method == PRIMARY_WRITE {
                        let Ok(_permit) = writes.clone().try_acquire_owned() else {
                            return;
                        };
                        first_handshake.take();
                        let body = tokio::time::timeout_at(data_by, async {
                            let len = checked_len(socket.read_u32().await? as usize, MAX_BODY)?;
                            let credit = primary_bytes
                                .clone()
                                .acquire_many_owned(len as u32)
                                .await
                                .map_err(io::Error::other)?;
                            let mut bytes = vec![0; len];
                            socket.read_exact(&mut bytes).await?;
                            let decoder = primary_decoders
                                .clone()
                                .acquire_owned()
                                .await
                                .map_err(io::Error::other)?;
                            Ok::<_, io::Error>(PeerBody {
                                bytes,
                                _credits: Some((credit, decoder)),
                            })
                        })
                        .await;
                        let Ok(Ok(body)) = body else {
                            return;
                        };
                        let outcome =
                            tokio::time::timeout_at(accepted + PRIMARY_SERVER_TIMEOUT, async {
                                // On HWPEER01, EOF can mean a valid write-half-close.
                                // On HWPEER02 keep-alive streams, any EOF or extra byte cancels.
                                let mut unexpected = [0; 1];
                                let result = tokio::select! {
                                    _ = async {
                                        let read = socket.read(&mut unexpected).await;
                                        if !keep_alive && matches!(read, Ok(0)) {
                                            std::future::pending::<()>().await;
                                        }
                                    } => return Err(io::Error::new(
                                        io::ErrorKind::ConnectionAborted,
                                        "peer cancelled primary write",
                                    )),
                                    result = handle(sender, method, body) => result,
                                };
                                send_reply(&mut socket, method, result).await
                            })
                            .await;
                        matches!(outcome, Ok(Ok(())))
                    } else if is_control_method(method) {
                        let outcome = tokio::time::timeout_at(control_by, async {
                            let _permit = control_connections
                                .clone()
                                .acquire_owned()
                                .await
                                .map_err(io::Error::other)?;
                            first_handshake.take();
                            let len = socket.read_u32().await?;
                            let mut bytes = vec![0; checked_len(len as usize, body_limit(method))?];
                            socket.read_exact(&mut bytes).await?;
                            let body = PeerBody {
                                bytes,
                                _credits: None,
                            };
                            let result = handle(sender, method, body).await;
                            send_reply(&mut socket, method, result).await
                        })
                        .await;
                        matches!(outcome, Ok(Ok(())))
                    } else {
                        let outcome = tokio::time::timeout_at(data_by, async {
                            let _permit = connections
                                .clone()
                                .acquire_owned()
                                .await
                                .map_err(io::Error::other)?;
                            first_handshake.take();
                            let data_permit = match method {
                                REBUILD_CHUNK => Some(
                                    rebuilds
                                        .clone()
                                        .try_acquire_owned()
                                        .map_err(io::Error::other)?,
                                ),
                                REPLICATE => Some(
                                    replicas
                                        .clone()
                                        .try_acquire_owned()
                                        .map_err(io::Error::other)?,
                                ),
                                READ | READ_PARTIAL_RATE => {
                                    Some(match reads.clone().try_acquire_owned() {
                                        Ok(permit) => permit,
                                        Err(TryAcquireError::NoPermits) => {
                                            // Allow one extra socket to wait before reading its body.
                                            let _waiting = read_waiters
                                                .clone()
                                                .try_acquire_owned()
                                                .map_err(io::Error::other)?;
                                            reads
                                                .clone()
                                                .acquire_owned()
                                                .await
                                                .map_err(io::Error::other)?
                                        }
                                        Err(err) => return Err(io::Error::other(err)),
                                    })
                                }
                                _ => None,
                            };
                            let len = socket.read_u32().await?;
                            let mut bytes = vec![0; checked_len(len as usize, body_limit(method))?];
                            socket.read_exact(&mut bytes).await?;
                            let body = PeerBody {
                                bytes,
                                _credits: None,
                            };
                            let (result, _data_permit) = if matches!(
                                method,
                                REPLICATE | READ | READ_PARTIAL_RATE | REBUILD_CHUNK
                            ) {
                                // A socket timeout must not release the slot while blocking work runs.
                                let handle = handle.clone();
                                tokio::spawn(async move {
                                    (handle(sender, method, body).await, data_permit)
                                })
                                .await
                                .map_err(io::Error::other)?
                            } else {
                                (handle(sender, method, body).await, data_permit)
                            };
                            send_reply(&mut socket, method, result).await
                        })
                        .await;
                        matches!(outcome, Ok(Ok(())))
                    };

                    if !keep_alive || !ok {
                        return;
                    }
                }
            });
        }
    }
}

async fn send_reply(
    socket: &mut AsyncStream,
    method: u8,
    result: Result<Vec<u8>, String>,
) -> io::Result<()> {
    let reply = match result {
        Ok(bytes) if bytes.len() <= reply_limit(method) => bytes,
        Ok(_) => reply::<()>(Err("peer response exceeds frame limit".into()))?,
        Err(err) => reply::<()>(Err(err))?,
    };
    socket.write_u32(reply.len() as u32).await?;
    socket.write_all(&reply).await
}

struct DeadlineSocket<'a> {
    socket: &'a mut TcpStream,
    deadline: Instant,
}

impl DeadlineSocket<'_> {
    fn remaining(&self) -> io::Result<Duration> {
        let time = self.deadline.saturating_duration_since(Instant::now());
        if time.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "primary RPC timed out",
            ));
        }
        Ok(time)
    }
}

impl Read for DeadlineSocket<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(self.remaining()?))?;
        self.socket.read(buf)
    }
}

impl Write for DeadlineSocket<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.remaining()?))?;
        self.socket.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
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
    if matches!(method, REBUILD_CHUNK | REBUILD_INSTALLED) {
        return 4096;
    }
    if method == READ_PARTIAL_RATE {
        MAX_RATE_RPC_BODY
    } else if (PRIMARY_WRITE..=READ).contains(&method) {
        MAX_BODY
    } else {
        MAX_RAFT_BODY
    }
}

fn reply_limit(method: u8) -> usize {
    if method == REBUILD_CHUNK {
        return REBUILD_CHUNK_BYTES + 64;
    }
    if method == READ_PARTIAL_RATE {
        MAX_RATE_RPC_BODY
    } else {
        MAX_BODY
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn checked_len(len: usize, max: usize) -> io::Result<usize> {
    if len == 0 || len > max {
        return Err(invalid("invalid peer frame length"));
    }
    Ok(len)
}

pub(crate) fn reply<T: Serialize>(response: Result<T, String>) -> io::Result<Vec<u8>> {
    Ok(serde_json::to_vec(&response)?)
}

pub(crate) fn decode_reply<T: DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    serde_json::from_slice::<Result<T, String>>(bytes)?.map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc;
    use tokio::time::timeout;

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

    async fn send_read(rpc: &PeerRpc) -> AsyncStream {
        let (addr, request) = rpc.encode(2, READ, &()).unwrap();
        let mut socket = AsyncStream::connect(addr).await.unwrap();
        socket.write_all(&request).await.unwrap();
        socket
    }

    #[tokio::test]
    async fn fifth_read_waits_while_peer_heartbeat_progresses() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = PeerRpc::new(1, Arc::new(BTreeMap::from([(1, addr), (2, addr)])), [7; 32]);
        let server = client.with_id(2);
        let (entered, mut admitted) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let read_gate = release.clone();
        let server = tokio::spawn(server.serve(listener, move |_, method, _| {
            let entered = entered.clone();
            let read_gate = read_gate.clone();
            async move {
                if method == READ {
                    entered.send(()).unwrap();
                    read_gate.acquire().await.unwrap().forget();
                }
                reply(Ok(method)).map_err(|err| err.to_string())
            }
        }));

        let mut reads = Vec::new();
        for _ in 0..READ_CONCURRENCY {
            reads.push(send_read(&client).await);
        }
        for _ in 0..READ_CONCURRENCY {
            assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(()));
        }

        let mut waiting = Vec::new();
        for _ in 0..READ_WAITERS {
            waiting.push(send_read(&client).await);
        }
        assert!(
            timeout(Duration::from_millis(50), waiting[0].peek(&mut [0; 1]))
                .await
                .is_err(),
            "queued read sockets must stay open with no response while all active reads are held"
        );
        let overflow = send_read(&client).await;
        let closed = timeout(Duration::from_secs(1), overflow.peek(&mut [0; 1]))
            .await
            .expect("an overflow read must be rejected while all waiting slots are occupied");
        assert!(matches!(closed, Ok(0) | Err(_)));
        let heartbeat: u8 = client.call_async(2, HEARTBEAT, &(), TIMEOUT).await.unwrap();
        assert_eq!(heartbeat, HEARTBEAT);
        assert_eq!(admitted.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        release.add_permits(READ_WAITERS);
        for _ in 0..READ_WAITERS {
            assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(()));
        }
        release.add_permits(READ_CONCURRENCY);
        reads.extend(waiting);
        for mut socket in reads {
            let len = socket.read_u32().await.unwrap();
            let mut body = vec![0; checked_len(len as usize, MAX_BODY).unwrap()];
            socket.read_exact(&mut body).await.unwrap();
            assert_eq!(decode_reply::<u8>(&body).unwrap(), READ);
        }
        server.abort();
    }

    #[tokio::test]
    async fn full_primary_lane_preserves_other_peer_methods_and_half_closed_reply() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = PeerRpc::new(1, Arc::new(BTreeMap::from([(1, addr), (2, addr)])), [7; 32]);
        let server = client.with_id(2);
        let (entered, mut admitted) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let server = tokio::spawn(server.serve(listener, {
            let release = release.clone();
            move |_, method, body| {
                drop(body);
                let release = release.clone();
                let entered = entered.clone();
                async move {
                    if method == PRIMARY_WRITE {
                        entered.send(()).unwrap();
                        release.acquire().await.unwrap().forget();
                    }
                    reply(Ok(method)).map_err(|error| error.to_string())
                }
            }
        }));

        let (_, frame) = client.encode(2, PRIMARY_WRITE, &()).unwrap();
        let mut writes = Vec::new();
        for _ in 0..PRIMARY_CONNECTIONS {
            let mut socket = AsyncStream::connect(addr).await.unwrap();
            socket.write_all(&frame).await.unwrap();
            assert_eq!(timeout(TIMEOUT, admitted.recv()).await.unwrap(), Some(()));
            writes.push(socket);
        }
        writes[0].shutdown().await.unwrap();
        let mut overflow = AsyncStream::connect(addr).await.unwrap();
        let _ = overflow.write_all(&frame).await;
        let closed = timeout(TIMEOUT, overflow.peek(&mut [0; 1])).await.unwrap();
        assert!(matches!(closed, Ok(0) | Err(_)));

        for method in [READ, REPLICATE, HEARTBEAT, VOTE] {
            let reply: u8 = client.call_async(2, method, &(), TIMEOUT).await.unwrap();
            assert_eq!(reply, method);
        }
        release.add_permits(PRIMARY_CONNECTIONS);
        for mut socket in writes {
            let response = timeout(TIMEOUT, async {
                let len = socket.read_u32().await.unwrap();
                let mut body = vec![0; checked_len(len as usize, MAX_BODY).unwrap()];
                socket.read_exact(&mut body).await.unwrap();
                decode_reply::<u8>(&body).unwrap()
            })
            .await
            .unwrap();
            assert_eq!(response, PRIMARY_WRITE);
        }
        server.abort();
    }

    #[tokio::test]
    async fn keepalive_reuses_pooled_connections_and_isolates_control_from_data_saturation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = PeerRpc::new(1, Arc::new(BTreeMap::from([(1, addr), (2, addr)])), [9; 32]);
        let server = client.with_id(2);
        let calls = Arc::new(AtomicUsize::new(0));
        let (verify_entered, mut verify_admitted) = mpsc::unbounded_channel();
        let verify_release = Arc::new(Semaphore::new(0));
        let server_task = tokio::spawn(server.serve(listener, {
            let calls = calls.clone();
            let verify_release = verify_release.clone();
            move |_, method, body| {
                let calls = calls.clone();
                let verify_entered = verify_entered.clone();
                let verify_release = verify_release.clone();
                async move {
                    calls.fetch_add(1, Ordering::Relaxed);
                    if method == VERIFY {
                        verify_entered.send(()).unwrap();
                        verify_release.acquire().await.unwrap().forget();
                    }
                    reply(Ok((method, body.len()))).map_err(|e| e.to_string())
                }
            }
        }));

        // Sequential calls reuse the single pooled connection for both JSON and binary payloads.
        let c = client.clone();
        tokio::task::spawn_blocking(move || {
            for i in 0..8usize {
                let (m, n): (u8, usize) = c.call(2, ROUTING, &()).unwrap();
                assert_eq!((m, n), (ROUTING, 4));
                let payload = vec![0x42u8; 32 + i];
                let (m, n): (u8, usize) = c.call_raw(2, REPLICATE, &payload).unwrap();
                assert_eq!((m, n), (REPLICATE, 32 + i));
            }
            assert_eq!(c.pool.idle.lock().get(&addr).map(Vec::len), Some(1));
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 16);

        // Saturate every data-plane slot with VERIFY; Raft/control methods must still succeed.
        let (_, verify_frame) = client.encode(2, VERIFY, &()).unwrap();
        let mut holders = Vec::new();
        for _ in 0..DATA_CONNECTIONS {
            let mut s = AsyncStream::connect(addr).await.unwrap();
            s.write_all(&verify_frame).await.unwrap();
            assert_eq!(
                timeout(TIMEOUT, verify_admitted.recv()).await.unwrap(),
                Some(())
            );
            holders.push(s);
        }
        for method in [VOTE, APPEND, HEARTBEAT, ROUTING] {
            let (m, _): (u8, usize) = client.call_async(2, method, &(), TIMEOUT).await.unwrap();
            assert_eq!(m, method);
        }
        verify_release.add_permits(DATA_CONNECTIONS);
        for mut s in holders {
            let len = s.read_u32().await.unwrap();
            let mut body = vec![0; checked_len(len as usize, MAX_BODY).unwrap()];
            s.read_exact(&mut body).await.unwrap();
            let (m, _): (u8, usize) = decode_reply(&body).unwrap();
            assert_eq!(m, VERIFY);
        }
        server_task.abort();
    }

    #[tokio::test]
    async fn gateway_sender_allowed_only_for_client_and_status_methods() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peers = Arc::new(BTreeMap::from([(1, addr), (2, addr)]));
        let server = PeerRpc::new(2, Arc::clone(&peers), [5; 32]);
        let gateway = PeerRpc::new(GATEWAY_SENDER_ID, Arc::clone(&peers), [5; 32]);
        let server_task = tokio::spawn(server.serve(listener, |_, method, _| async move {
            reply(Ok(method)).map_err(|e| e.to_string())
        }));

        for allowed in [
            ROUTING,
            ENSURE_ROUTE,
            PRIMARY_WRITE,
            READ,
            READ_PARTIAL_RATE,
            VERIFY,
            VERIFY_BATCH,
            METADATA_WRITE,
            METADATA_READ,
            STATUS,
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
            REBUILD_CHUNK,
            REBUILD_INSTALLED,
        ] {
            let err = gateway
                .call_async::<_, u8>(2, forbidden, &(), TIMEOUT)
                .await
                .expect_err("gateway must not invoke Raft/replication methods");
            assert_ne!(err.kind(), io::ErrorKind::TimedOut);
        }
        server_task.abort();
    }
}

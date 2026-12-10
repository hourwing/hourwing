//! Single-batch replication to an enrolled child process over an inherited Unix socket.
//! The supervisor supplies both ends with the placement. No listener or public route
//! accepts registrations. A session is consumed even if its response is lost.
use crate::receipts::{fingerprint, verify_pair, BatchId, DurableReceipt, Instance, Placement};
use crate::{decode_write_request, WriteProtocol};
use bytes::Bytes;
use hourwing_engine::replica_batch::{ReplicaBatch, ReplicaKey, ReplicaMember};
use hourwing_engine::store::{Batch, ReplicaEnrollment, ReplicaRole, Store};
use hourwing_engine::Error;
use hourwing_faultfs::{Fs, RealFs};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::sync::OwnedSemaphorePermit;

pub(crate) mod local;

pub const MAX_APPEND: usize = 1 << 20;
const HELLO: &[u8; 8] = b"CDBHEL02";
const PREPARE: &[u8; 8] = b"CDBPRE02";
const READY: &[u8; 8] = b"CDBRDY02";
const APPEND: &[u8; 8] = b"CDBAPP02";
const SYNCED: &[u8; 8] = b"CDBACK01";

#[derive(Clone, Copy, PartialEq, Eq)]
enum WireFormat {
    LegacyFloats,
    V1Histograms,
    V2,
}

struct WriteTags {
    prepare: &'static [u8; 8],
    ready: &'static [u8; 8],
    append: &'static [u8; 8],
}

impl WireFormat {
    fn for_request(protocol: WriteProtocol, batch: &Batch<'_>) -> Self {
        match protocol {
            WriteProtocol::V1 if batch.has_histograms() => Self::V1Histograms,
            WriteProtocol::V1 => Self::LegacyFloats,
            WriteProtocol::V2 => Self::V2,
        }
    }

    fn protocol(self) -> WriteProtocol {
        match self {
            Self::LegacyFloats | Self::V1Histograms => WriteProtocol::V1,
            Self::V2 => WriteProtocol::V2,
        }
    }

    fn tags(self) -> WriteTags {
        match self {
            Self::LegacyFloats => WriteTags {
                prepare: PREPARE,
                ready: READY,
                append: APPEND,
            },
            Self::V1Histograms => WriteTags {
                prepare: b"CDBPRE11",
                ready: b"CDBRDY11",
                append: b"CDBAPP11",
            },
            Self::V2 => WriteTags {
                prepare: b"CDBPRE20",
                ready: b"CDBRDY20",
                append: b"CDBAPP20",
            },
        }
    }

    fn read_prepare(sock: &mut UnixStream) -> Result<Self, Error> {
        let tag = read_bytes::<8>(sock)?;
        [Self::LegacyFloats, Self::V1Histograms, Self::V2]
            .into_iter()
            .find(|format| format.tags().prepare == &tag)
            .ok_or_else(|| refused("unexpected replica prepare frame"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Member {
    pub instance: Instance,
    pub store_id: u64,
}

impl From<Member> for ReplicaMember {
    fn from(m: Member) -> Self {
        Self {
            node: m.instance.node,
            incarnation: m.instance.incarnation,
            store_id: m.store_id,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Installation {
    pub stream: u32,
    pub epoch: u64,
    pub primary: Member,
    pub secondary: Member,
}

fn refused(reason: &'static str) -> Error {
    Error::Failed(reason.into())
}

impl Installation {
    /// The supervisor supplies this ordered pair when it provisions or reopens each disk.
    pub fn enrollment(self, role: ReplicaRole) -> ReplicaEnrollment {
        ReplicaEnrollment {
            stream: self.stream,
            epoch: self.epoch,
            primary: self.primary.into(),
            secondary: self.secondary.into(),
            role,
        }
    }

    fn placement(self) -> Placement {
        Placement {
            shard: u64::from(self.stream),
            epoch: self.epoch,
            owners: [self.primary.instance, self.secondary.instance],
        }
    }

    fn words(self) -> [u64; 8] {
        let [a, b] = [self.primary, self.secondary];
        [
            u64::from(self.stream),
            self.epoch,
            a.instance.node,
            a.instance.incarnation,
            a.store_id,
            b.instance.node,
            b.instance.incarnation,
            b.store_id,
        ]
    }
}

fn io(e: std::io::Error) -> Error {
    Error::io("supervised replica socket", e)
}

fn configure(sock: &UnixStream) -> Result<(), Error> {
    let limit = Some(Duration::from_secs(10));
    // The inherited endpoint can carry O_NONBLOCK from the supervisor.
    sock.set_nonblocking(false).map_err(io)?;
    sock.set_read_timeout(limit).map_err(io)?;
    sock.set_write_timeout(limit).map_err(io)
}

fn read_bytes<const N: usize>(sock: &mut UnixStream) -> Result<[u8; N], Error> {
    let mut buf = [0; N];
    sock.read_exact(&mut buf).map_err(io)?;
    Ok(buf)
}

fn read_words<const N: usize>(sock: &mut UnixStream) -> Result<[u64; N], Error> {
    let mut words = [0; N];
    for w in &mut words {
        *w = u64::from_be_bytes(read_bytes(sock)?);
    }
    Ok(words)
}

fn write_words(sock: &mut UnixStream, words: &[u64]) -> Result<(), Error> {
    for w in words {
        sock.write_all(&w.to_be_bytes()).map_err(io)?;
    }
    Ok(())
}

fn tag(sock: &mut UnixStream, expected: &[u8; 8]) -> Result<(), Error> {
    if &read_bytes::<8>(sock)? != expected {
        return Err(refused("unexpected replica frame"));
    }
    Ok(())
}

fn decode_append(protocol: WriteProtocol, raw: &[u8]) -> Result<Batch<'_>, Error> {
    let batch = decode_write_request(protocol, raw, None)?;
    if batch.n_samples() == 0 {
        return Err(Error::invalid("supervised batch has no rows"));
    }
    Ok(batch)
}

pub(crate) fn identity(install: Installation, sequence: u64, digest: [u8; 32]) -> ReplicaBatch {
    ReplicaBatch {
        key: ReplicaKey {
            stream: install.stream,
            epoch: install.epoch,
            sequence,
            primary: install.primary.into(),
            secondary: install.secondary.into(),
        },
        digest,
    }
}

struct Preparation {
    count: usize,
    basis: [u8; 32],
    proposal_is_latest: bool,
}

// LSNs order local records but differ between disks. Hash the same fixed-width keys and
// digests in that order. Only an identical retry of a single trailing record may bridge
// one-sided persistence. Interior retries must compare the full ordered histories.
fn prepare<F: Fs + Clone + 'static>(
    store: &Store<F>,
    install: Installation,
    batch: ReplicaBatch,
) -> Result<Preparation, Error> {
    let mut history = store.replica_history(batch)?;
    let count = history.len();
    let at_tail = history.last().is_some_and(|r| r.batch == batch);
    let proposal_is_latest = at_tail || !history.iter().any(|r| r.batch == batch);
    if at_tail {
        history.pop();
    }
    let mut hash = Sha256::new();
    hash.update(b"cardinaldb-ordered-replica-v1");
    for word in install.words() {
        hash.update(word.to_be_bytes());
    }
    for receipt in history {
        hash.update(receipt.batch.key.sequence.to_be_bytes());
        hash.update(receipt.batch.digest);
    }
    Ok(Preparation {
        count,
        proposal_is_latest,
        basis: hash.finalize().into(),
    })
}

fn persist<F: Fs + Clone + 'static>(
    store: &Store<F>,
    identity: ReplicaBatch,
    prepared: &Preparation,
    decoded: &mut Batch<'_>,
) -> Result<(u64, u64), Error> {
    let last = match store.ingest_prepared_replica(decoded, identity, prepared.count) {
        Err(err @ Error::Invalid(_)) => {
            store.check_stream_epoch(identity.key.stream, identity.key.epoch)?;
            return Err(err);
        }
        result => result?,
    };
    store.wait_durable(last)?;
    // A cached response must pass the same fence as a fresh append. Attest the
    // original durable prefix even if a later batch has advanced the WAL.
    store.check_stream_epoch(identity.key.stream, identity.key.epoch)?;
    Ok((last, last + 1))
}

/// Serve exactly one append. Only the supervisor may hand this process its connected FD.
/// The receiver derives its identity from its local enrollment plus the locked Store.
pub struct ReplicaSession<'a, F: Fs + Clone + 'static> {
    sock: UnixStream,
    install: Installation,
    store: &'a Store<F>,
}

impl<'a, F: Fs + Clone + 'static> ReplicaSession<'a, F> {
    pub fn accept(
        mut sock: UnixStream,
        install: Installation,
        store: &'a Store<F>,
    ) -> Result<Self, Error> {
        store.check_replica_enrollment(install.enrollment(ReplicaRole::Secondary))?;
        configure(&sock)?;
        sock.write_all(HELLO).map_err(io)?;
        write_words(&mut sock, &install.words())?;
        write_words(&mut sock, &[u64::from(std::process::id())])?;
        Ok(Self {
            sock,
            install,
            store,
        })
    }

    pub fn read_append(mut self) -> Result<StagedAppend<'a, F>, Error> {
        let sock = &mut self.sock;
        let install = self.install;
        let format = WireFormat::read_prepare(sock)?;
        let tags = format.tags();
        let [sequence] = read_words(sock)?;
        let digest = read_bytes::<32>(sock)?;
        let batch = identity(install, sequence, digest);
        let prepared = prepare(self.store, install, batch)?;
        sock.write_all(tags.ready).map_err(io)?;
        sock.write_all(&prepared.basis).map_err(io)?;
        tag(sock, tags.append)?;
        if read_bytes::<32>(sock)? != prepared.basis {
            return Err(refused("append has a different prepared history"));
        }
        if read_words::<8>(sock)? != install.words() {
            return Err(refused("append outside enrollment"));
        }
        let [confirmed_sequence, len] = read_words(sock)?;
        if confirmed_sequence != sequence || sequence == 0 || len == 0 || len > MAX_APPEND as u64 {
            return Err(refused("invalid replica batch header"));
        }
        let sent = read_bytes::<32>(sock)?;
        let mut raw = vec![0; len as usize];
        sock.read_exact(&mut raw).map_err(io)?;
        let actual = fingerprint(format.protocol(), &raw);
        if actual != sent || actual != digest {
            return Err(refused("append payload mismatch"));
        }
        Ok(StagedAppend {
            session: self,
            raw,
            format,
            sequence,
            digest: actual,
            prepared,
        })
    }
}

/// Validated bytes, still unacknowledged. Only the persistence step can write a receipt.
pub struct StagedAppend<'a, F: Fs + Clone + 'static> {
    session: ReplicaSession<'a, F>,
    raw: Vec<u8>,
    format: WireFormat,
    sequence: u64,
    digest: [u8; 32],
    prepared: Preparation,
}

impl<F: Fs + Clone + 'static> StagedAppend<'_, F> {
    pub fn persist_and_reply(self) -> Result<(), Error> {
        let Self {
            session,
            raw,
            format,
            sequence,
            digest,
            prepared,
        } = self;
        let ReplicaSession {
            mut sock,
            install,
            store,
        } = session;
        let protocol = format.protocol();
        let mut batch = decode_append(protocol, &raw)?;
        if WireFormat::for_request(protocol, &batch) != format {
            return Err(refused(
                "replica append payload does not match its frame format",
            ));
        }
        let (last, durable) = persist(
            store,
            identity(install, sequence, digest),
            &prepared,
            &mut batch,
        )?;
        let member = install.secondary.instance;
        sock.write_all(SYNCED).map_err(io)?;
        write_words(
            &mut sock,
            &[
                member.node,
                member.incarnation,
                store.store_id(),
                u64::from(install.stream),
                install.epoch,
                sequence,
                last,
                durable,
            ],
        )?;
        sock.write_all(&digest).map_err(io)
    }
}

pub struct SupervisedWriter {
    local: Arc<Store<RealFs>>,
    install: Installation,
    sequence: u64,
    pid: u32,
    channel: Mutex<Option<UnixStream>>,
    active: Arc<RwLock<bool>>,
}

pub struct Pending {
    _flight: OwnedSemaphorePermit,
    basis: [u8; 32],
    authority: Arc<RwLock<bool>>,
    sock: UnixStream,
    install: Installation,
    format: WireFormat,
    batch: BatchId,
    local: DurableReceipt,
}

impl SupervisedWriter {
    /// The socket is one endpoint of the pair created for this specific child.
    /// Its advertised PID alone is insufficient to authenticate an arbitrary connection.
    pub fn new(
        local: Arc<Store<RealFs>>,
        install: Installation,
        sequence: u64,
        child_pid: u32,
        socket: UnixStream,
    ) -> Result<Self, Error> {
        local.check_replica_enrollment(install.enrollment(ReplicaRole::Primary))?;
        if sequence == 0 || child_pid == 0 {
            return Err(refused("invalid replica batch sequence or child PID"));
        }
        configure(&socket)?;
        Ok(Self {
            local,
            install,
            sequence,
            pid: child_pid,
            channel: Mutex::new(Some(socket)),
            active: Arc::new(RwLock::new(true)),
        })
    }

    pub fn revoke(&self) -> Result<(), Error> {
        *self.active.write().map_err(|_| Error::Closed)? = false;
        Ok(())
    }

    /// Append an uncompressed Prometheus Remote Write 1.0 request.
    pub fn append(&self, raw: &[u8]) -> Result<Pending, Error> {
        self.append_with_protocol(WriteProtocol::V1, raw)
    }

    /// Decode the explicitly selected schema from the same uncompressed bytes that
    /// will go on the wire. Call on a blocking thread when using an async runtime.
    pub fn append_with_protocol(
        &self,
        protocol: WriteProtocol,
        raw: &[u8],
    ) -> Result<Pending, Error> {
        if raw.is_empty() || raw.len() > MAX_APPEND {
            return Err(Error::invalid("supervised batch size"));
        }
        let mut decoded = decode_append(protocol, raw)?;
        let format = WireFormat::for_request(protocol, &decoded);
        let tags = format.tags();
        let mut sock = self
            .channel
            .lock()
            .map_err(|_| Error::Closed)?
            .take()
            .ok_or_else(|| refused("supervised session already consumed"))?;
        let flight = self.local.try_supervised_flight()?;
        tag(&mut sock, HELLO)?;
        if read_words::<8>(&mut sock)? != self.install.words()
            || read_words::<1>(&mut sock)? != [u64::from(self.pid)]
        {
            return Err(refused("replica process or enrollment mismatch"));
        }
        let active = self.active.read().map_err(|_| Error::Closed)?;
        if !*active {
            return Err(refused("placement revoked"));
        }
        let proposal = identity(self.install, self.sequence, fingerprint(protocol, raw));
        let prepared = prepare(&self.local, self.install, proposal)?;
        // A legacy secondary rejects the new PREPARE tags instead of sending READY.
        sock.write_all(tags.prepare).map_err(io)?;
        write_words(&mut sock, &[self.sequence])?;
        sock.write_all(&proposal.digest).map_err(io)?;
        tag(&mut sock, tags.ready)?;
        if read_bytes::<32>(&mut sock)? != prepared.basis {
            return Err(refused(
                "ordered pair histories disagree; isolate installation",
            ));
        }
        let (last_lsn, durable_exclusive) =
            persist(&self.local, proposal, &prepared, &mut decoded)?;
        let batch = BatchId {
            ingress: self.install.primary.instance,
            sequence: self.sequence,
            protocol,
            payload: Bytes::copy_from_slice(raw),
        };
        let local = DurableReceipt {
            origin: batch.ingress,
            shard: u64::from(self.install.stream),
            epoch: self.install.epoch,
            batch: batch.clone(),
            last_lsn,
            durable_exclusive,
        };
        Ok(Pending {
            _flight: flight,
            basis: prepared.basis,
            authority: self.active.clone(),
            sock,
            install: self.install,
            format,
            batch,
            local,
        })
    }

    pub async fn confirm(&self, pending: Pending) -> Result<(), Error> {
        self.confirm_with_receipts(pending).await.map(|_| ())
    }

    /// Return the two observations only after checking the complete pair and current fence.
    pub async fn confirm_with_receipts(
        &self,
        pending: Pending,
    ) -> Result<[DurableReceipt; 2], Error> {
        if !Arc::ptr_eq(&pending.authority, &self.active)
            || !*self.active.read().map_err(|_| Error::Closed)?
        {
            return Err(refused(
                "pending batch belongs to another placement or sequence",
            ));
        }
        // Aborting confirm cannot stop a running blocking exchange. Keep the directory
        // lock as well as its flight permit alive until that worker actually exits.
        let owner = self.local.clone();
        let (pending, remote) = tokio::task::spawn_blocking(move || {
            let _directory_owner = owner;
            let mut pending = pending;
            let remote = pending.exchange()?;
            Ok::<_, Error>((pending, remote))
        })
        .await
        .map_err(|e| Error::Failed(e.to_string().into()))??;
        let active = self.active.read().map_err(|_| Error::Closed)?;
        let route = self.install.placement();
        verify_pair(
            route,
            (*active).then_some(&route),
            &pending.batch,
            [pending.local.clone(), remote.clone()],
        )?;
        self.local
            .check_stream_epoch(self.install.stream, self.install.epoch)?;
        Ok([pending.local, remote])
    }
}

impl Pending {
    fn exchange(&mut self) -> Result<DurableReceipt, Error> {
        let digest = self.batch.fingerprint();
        self.sock.write_all(self.format.tags().append).map_err(io)?;
        self.sock.write_all(&self.basis).map_err(io)?;
        write_words(&mut self.sock, &self.install.words())?;
        write_words(
            &mut self.sock,
            &[self.batch.sequence, self.batch.payload.len() as u64],
        )?;
        self.sock.write_all(&digest).map_err(io)?;
        self.sock.write_all(&self.batch.payload).map_err(io)?;
        tag(&mut self.sock, SYNCED)?;
        let [node, incarnation, disk, shard, epoch, sequence, last_lsn, durable_exclusive] =
            read_words(&mut self.sock)?;
        if read_bytes::<32>(&mut self.sock)? != digest || disk != self.install.secondary.store_id {
            return Err(refused("receipt disk or persisted batch digest mismatch"));
        }
        let remote = DurableReceipt {
            origin: Instance { node, incarnation },
            shard,
            epoch,
            batch: BatchId {
                sequence,
                ..self.batch.clone()
            },
            last_lsn,
            durable_exclusive,
        };
        Ok(remote)
    }
}

#[cfg(test)]
mod enrollment_tests;

#[cfg(test)]
mod protocol_tests;

#[cfg(test)]
mod tests {
    use super::*;

    // Feed actual wire responses into Pending::exchange and the same certificate check as HTTP.
    #[test]
    fn wire_receipt_must_match_member_disk_batch_digest_epoch_and_durable_range() {
        let primary = Member {
            instance: Instance {
                node: 1,
                incarnation: 4,
            },
            store_id: 101,
        };
        let secondary = Member {
            instance: Instance {
                node: 2,
                incarnation: 5,
            },
            store_id: 202,
        };
        let install = Installation {
            stream: 3,
            epoch: 8,
            primary,
            secondary,
        };
        let batch = BatchId {
            ingress: primary.instance,
            sequence: 19,
            protocol: WriteProtocol::V1,
            payload: Bytes::from_static(b"test payload"),
        };
        let valid = [2, 5, 202, 3, 8, 19, 40, 41];
        for case in [
            "valid",
            "node",
            "incarnation",
            "disk",
            "stream",
            "epoch",
            "sequence",
            "coverage",
            "payload",
        ] {
            let mut words = valid;
            let mut hash = batch.fingerprint();
            match case {
                "node" => words[0] = 1,
                "incarnation" => words[1] += 1,
                "disk" => words[2] += 1,
                "stream" => words[3] += 1,
                "epoch" => words[4] += 1,
                "sequence" => words[5] -= 1,
                "coverage" => words[7] = words[6],
                "payload" => hash[31] ^= 1,
                "valid" => (),
                _ => unreachable!(),
            }
            let (client, mut peer) = UnixStream::pair().unwrap();
            peer.write_all(SYNCED).unwrap();
            write_words(&mut peer, &words).unwrap();
            peer.write_all(&hash).unwrap();
            let mut pending = Pending {
                _flight: Arc::new(tokio::sync::Semaphore::new(1))
                    .try_acquire_owned()
                    .unwrap(),
                basis: [0; 32],
                authority: Arc::new(RwLock::new(true)),
                sock: client,
                install,
                format: WireFormat::LegacyFloats,
                batch: batch.clone(),
                local: DurableReceipt {
                    origin: primary.instance,
                    shard: 3,
                    epoch: 8,
                    batch: batch.clone(),
                    last_lsn: 1,
                    durable_exclusive: 2,
                },
            };
            let route = install.placement();
            let result = pending.exchange().and_then(|remote| {
                verify_pair(route, Some(&route), &pending.batch, [pending.local, remote])
            });
            assert_eq!(result.is_ok(), case == "valid", "{case}");
        }
    }
}

// FROZEN (2026-11-30): Fixed two-shard single-process path retired by cluster-architecture-decisions.md (D1-D12).
// Only fix build/test blockers here; all new distributed work goes into hourwing-cluster (Tablet/PacificA).
//! Two fixed shard placements in one process. A write that stops partway leaves
//! durable rows on the disks. Only the same request can complete that coverage.
use crate::receipts::{fingerprint, BatchId};
use crate::replica::local::{request_sequence, LocalPair};
use crate::replica::{Installation, MAX_APPEND};
use crate::{push_write_series, visit_write_request, WriteProtocol};
use bytes::Bytes;
use hourwing_engine::labels::{canonicalize_slice, hash_128, Label};
use hourwing_engine::metric_metadata::Updates;
use hourwing_engine::store::{Batch, ReplicaRole, Store, StoreConfig, MAX_SAMPLES_PER_FRAME};
use hourwing_engine::wal::{BODY_HEADER_LEN, MAX_FORMAT_BODY};
use hourwing_engine::Error;
use hourwing_faultfs::{
    protocol::{atomic_replace, stabilize_manifest},
    read_exact_at, File as _, Fs, LockGuard, Open, RealFs,
};
use hourwing_remote::{histogram, MetricMetadata, ProtoError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs::{self, File};
use std::io::{ErrorKind, Read};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::RwLock;

#[cfg(debug_assertions)]
mod inspect;
mod layout;
pub(crate) mod metadata;
mod progressive;
pub use progressive::{ReadGap, MAX_REPAIR_BYTES};

#[cfg(test)]
use layout::EPOCH;
use layout::{
    installation, read_layout, routing_identity, valid_ids, LAYOUT_FORMAT, SHARD_SPLIT, SLOT_COUNT,
};

type Disk = Store<RealFs>;
type Fingerprint = [u8; 32];
type ControlRecords = (
    Option<Fingerprint>,
    Option<Fingerprint>,
    [usize; 2],
    Option<Fingerprint>,
);
pub(crate) const CONTROL: &str = "coverage-v1.json";
const CONTROL_TMP: &str = "coverage-v1.tmp";
pub(crate) const LAYOUT: &str = "layout-v1.json";

#[derive(Clone, Copy, Default)]
struct Control {
    committed: [Option<Fingerprint>; 2],
    metadata_bytes: [usize; 2],
    pending: Option<Fingerprint>,
    proofs: [Option<CommittedProof>; 2],
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CommittedProof {
    receipts: Fingerprint,
    metadata: Fingerprint,
}

enum Members {
    LegacyPair(LocalPair),
    ProgressivePair {
        pair: LocalPair,
        directories: [progressive::MemberDirectory; 2],
    },
    Solo {
        disk: Disk,
        role: ReplicaRole,
        directory: progressive::MemberDirectory,
        offline: Error,
    },
    Rejected(Error),
}

struct Coverage {
    control: Control,
    poisoned: bool,
    #[cfg(debug_assertions)]
    fault_after: Option<usize>,
}

pub struct ShardSet {
    root: PathBuf,
    fs: RealFs,
    layout: layout::Layout,
    members: [Members; 2],
    coverage: RwLock<Coverage>,
    metadata_agreement: [metadata::CatalogAgreement; 2],
    _lock: LockGuard,
}

fn unavailable(message: impl Into<std::sync::Arc<str>>) -> Error {
    Error::Failed(message.into())
}

fn local_error(context: &'static str) -> impl FnOnce(std::io::Error) -> Error {
    move |error| Error::io(context, error)
}

fn disk_path(root: &Path, shard: usize, role: ReplicaRole) -> PathBuf {
    let name = match role {
        ReplicaRole::Primary => "primary",
        ReplicaRole::Secondary => "secondary",
    };
    root.join(format!("shard-{shard}/{name}"))
}

fn read_file(fs: &RealFs, path: &Path, limit: u64) -> Result<Vec<u8>, Error> {
    let file = fs
        .open(path, Open::READ)
        .map_err(local_error("open shard control file"))?;
    let size = file
        .metadata()
        .map_err(local_error("stat shard control file"))?
        .len;
    if size > limit {
        return Err(Error::corrupt("oversized shard control file"));
    }
    let mut bytes = vec![0; size as usize];
    read_exact_at(&file, &mut bytes, 0).map_err(local_error("read shard control file"))?;
    Ok(bytes)
}

fn read_control(fs: &RealFs, root: &Path) -> Result<Control, Error> {
    let invalid = |error| Error::corrupt(format!("invalid shard coverage: {error}"));
    let mut fields: Vec<Value> =
        serde_json::from_slice(&read_file(fs, &root.join(CONTROL), 4096)?).map_err(invalid)?;
    match fields.len() {
        3 => fields.insert(2, json!([0, 0])),
        4 | 5 => {}
        _ => return Err(Error::corrupt("invalid shard coverage length")),
    }
    let proofs = if fields.len() == 5 {
        serde_json::from_value(fields.pop().expect("fifth coverage field")).map_err(invalid)?
    } else {
        [None, None]
    };
    let (left, right, metadata_bytes, pending): ControlRecords =
        serde_json::from_value(Value::Array(fields)).map_err(invalid)?;
    metadata::remaining(metadata_bytes)
        .map_err(|_| Error::corrupt("invalid committed shard metadata byte counts"))?;
    Ok(Control {
        committed: [left, right],
        metadata_bytes,
        pending,
        proofs,
    })
}

fn save_control(fs: &RealFs, root: &Path, control: Control) -> Result<(), Error> {
    let [left, right] = control.committed;
    let bytes = if control.proofs.iter().any(Option::is_some) {
        serde_json::to_vec(&(
            left,
            right,
            control.metadata_bytes,
            control.pending,
            control.proofs,
        ))
    } else if control.metadata_bytes == [0, 0] {
        serde_json::to_vec(&[left, right, control.pending])
    } else {
        serde_json::to_vec(&(left, right, control.metadata_bytes, control.pending))
    }
    .expect("fixed JSON structure");
    atomic_replace(fs, &root.join(CONTROL_TMP), &root.join(CONTROL), &bytes)
        .map_err(local_error("publish shard coverage"))
}

fn open_disk(
    root: &Path,
    install: Installation,
    role: ReplicaRole,
    config: StoreConfig,
) -> Result<Disk, Error> {
    let path = disk_path(root, install.stream as usize, role);
    let fs = RealFs::default();
    if !fs
        .metadata(&path)
        .map_err(local_error("check enrolled store directory"))?
        .is_dir
    {
        return Err(Error::corrupt("expected enrolled store directory"));
    }
    Store::open_replica(fs, &path, config, install.enrollment(role))
}

fn successor_path(root: &Path, shard: usize, role: ReplicaRole) -> PathBuf {
    let role = match role {
        ReplicaRole::Primary => "primary",
        ReplicaRole::Secondary => "secondary",
    };
    root.join(format!("shard-{shard}/epoch-2/{role}"))
}

fn open_successor_disk(
    root: &Path,
    successor: &layout::Successor,
    role: ReplicaRole,
    config: StoreConfig,
) -> Result<Disk, Error> {
    let path = successor_path(root, successor.install.stream as usize, role);
    if path
        .canonicalize()
        .map_err(local_error("resolve shard successor"))?
        != path
    {
        return Err(Error::corrupt("expected a fixed shard successor directory"));
    }
    for name in ["data", "wal"] {
        if !fs::symlink_metadata(path.join(name))
            .map_err(local_error("check shard successor directory"))?
            .is_dir()
        {
            return Err(Error::corrupt(
                "invalid shard successor data or WAL directory",
            ));
        }
    }
    for name in ["LOCK", "MANIFEST"] {
        if !fs::symlink_metadata(path.join(name))
            .map_err(local_error("check shard successor file"))?
            .is_file()
        {
            return Err(Error::corrupt("invalid shard successor lock or manifest"));
        }
    }
    let mut entries =
        fs::read_dir(path.join("wal")).map_err(local_error("list shard successor WAL"))?;
    if entries
        .next()
        .transpose()
        .map_err(local_error("check shard successor WAL"))?
        .is_none()
    {
        return Err(Error::corrupt("shard successor WAL is missing"));
    }
    let open = match (successor.progressive, role) {
        (true, ReplicaRole::Primary) => Store::open_successor_progressive,
        (true, ReplicaRole::Secondary) => Store::open_successor_deferred,
        (false, _) => Store::open_successor,
    };
    let store = open(
        RealFs::default(),
        &path,
        config,
        successor.install.enrollment(role),
        successor.binding,
    )?;
    progressive::validate_binding(&store, successor, role)?;
    store.persisted_part_view().verify()?;
    Ok(store)
}

fn open_pair(
    root: &Path,
    layout: &layout::Layout,
    shard: usize,
    control: Control,
    config: StoreConfig,
) -> Result<LocalPair, Error> {
    let committed = control.committed[shard];
    let Some(successor) = &layout.successors[shard] else {
        let install = installation(shard, layout.ids);
        let pair = LocalPair {
            install,
            primary: open_disk(root, install, ReplicaRole::Primary, config.clone())?,
            secondary: open_disk(root, install, ReplicaRole::Secondary, config)?,
        };
        pair.validate_coverage(committed, control.pending, None, false)?;
        return Ok(pair);
    };
    let anchor = successor.local_anchor(committed)?;
    let retry = control
        .pending
        .filter(|digest| !successor.covered.contains(digest));
    let pair = LocalPair {
        install: successor.install,
        primary: open_successor_disk(root, successor, ReplicaRole::Primary, config.clone())?,
        secondary: open_successor_disk(root, successor, ReplicaRole::Secondary, config)?,
    };
    if successor.progressive {
        progressive::validate_pair(&pair, successor, control)?;
    } else {
        pair.validate_coverage(anchor, retry, Some(&successor.covered), false)?;
        metadata::validate_successor(shard, &pair, control)?;
    }
    Ok(pair)
}

fn lock(fs: &RealFs, root: &Path) -> Result<LockGuard, Error> {
    fs.lock_exclusive(&root.join("LOCK"))
        .map_err(local_error("lock shard directory"))
}

impl ShardSet {
    /// Check the committed HTTP coverage and fence only the selected secondary.
    pub fn fence_secondary(root: &Path, shard: usize, floor: u64) -> Result<Value, Error> {
        if shard >= 2 {
            return Err(Error::invalid("expected shard 0 or 1"));
        }
        let fs = RealFs::default();
        let root = root
            .canonicalize()
            .map_err(local_error("resolve shard directory"))?;
        let _lock = lock(&fs, &root)?;
        let layout = read_layout(&fs, &root)?;
        if layout.successors[shard].is_some() {
            return Err(Error::invalid(
                "fencing an active shard successor is unsupported",
            ));
        }
        let install = installation(shard, layout.ids);
        let control = read_control(&fs, &root)?;
        if control.pending.is_some() {
            return Err(unavailable("shard coverage has a pending request"));
        }
        for file in [LAYOUT, CONTROL] {
            stabilize_manifest(&fs, &root.join(file))
                .map_err(local_error("stabilize shard control file"))?;
        }
        let role = ReplicaRole::Secondary;
        let path = disk_path(&root, shard, role);
        if path
            .canonicalize()
            .map_err(local_error("resolve shard secondary"))?
            != path
        {
            return Err(Error::invalid(
                "expected enrolled shard secondary directory",
            ));
        }
        let covered = control.committed[shard];
        let mut proof = crate::fence::checkpoint_and_fence(
            &path,
            install.enrollment(role),
            floor,
            |manifest, bytes| {
                let latest = manifest
                    .replica_receipts
                    .last()
                    .map(|receipt| (receipt.batch.key.sequence, receipt.batch.digest));
                if latest != covered.map(|digest| (request_sequence(digest), digest)) {
                    return Err(unavailable(
                        "secondary history disagrees with committed shard sample fingerprint",
                    ));
                }
                if bytes != control.metadata_bytes[shard] {
                    return Err(unavailable(
                        "secondary metadata byte count disagrees with committed shard coverage",
                    ));
                }
                Ok(())
            },
        )?;
        proof["shard"] = json!(shard);
        proof["committed_sample_sha256"] = json!(covered.map(|digest| crate::fence::hex(&digest)));
        Ok(proof)
    }

    pub fn initialize(root: &Path) -> Result<(), Error> {
        let mut entropy = File::open("/dev/urandom").map_err(local_error("open system RNG"))?;
        let ids = loop {
            let mut bytes = [0; 32];
            entropy
                .read_exact(&mut bytes)
                .map_err(local_error("read system RNG"))?;
            let ids = std::array::from_fn(|i| {
                u64::from_be_bytes(bytes[i * 8..][..8].try_into().unwrap())
            });
            if valid_ids(ids) {
                break ids;
            }
        };
        let fs = RealFs::default();
        let name = root
            .file_name()
            .ok_or_else(|| Error::invalid("expected path to a new shard directory"))?;
        let parent = root
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .canonicalize()
            .map_err(local_error("resolve parent of shard directory"))?;
        let path = parent.join(name);
        let root = path.as_path();
        fs.mkdir(root)
            .map_err(local_error("create new shard directory"))?;
        fs.sync_dir(&parent)
            .map_err(local_error("sync parent of shard directory"))?;
        let _lock = lock(&fs, root)?;
        for shard in 0..2 {
            fs.mkdir(&root.join(format!("shard-{shard}")))
                .map_err(local_error("create shard subdirectory"))?;
            fs.sync_dir(root)
                .map_err(local_error("sync shard directory"))?;
            let install = installation(shard, ids);
            for role in [ReplicaRole::Primary, ReplicaRole::Secondary] {
                let store = Store::create_replica(
                    RealFs::default(),
                    &disk_path(root, shard, role),
                    StoreConfig::default(),
                    install.enrollment(role),
                )?;
                store.close()?;
            }
        }
        // The layout is published last, after all four enrolled stores are durable.
        save_control(&fs, root, Control::default())?;
        let layout = json!({
            "format": LAYOUT_FORMAT,
            "routing": routing_identity(),
            "store_ids": ids,
        });
        let bytes = serde_json::to_vec(&layout).expect("fixed JSON structure");
        atomic_replace(&fs, &root.join("layout-v1.tmp"), &root.join(LAYOUT), &bytes)
            .map_err(local_error("publish shard layout"))
    }

    pub fn open(root: &Path) -> Result<Self, Error> {
        let fs = RealFs::default();
        let root = root
            .canonicalize()
            .map_err(local_error("resolve shard directory"))?;
        let lock = lock(&fs, &root)?;
        let layout = read_layout(&fs, &root)?;
        let control = read_control(&fs, &root)?;
        for (shard, proof) in control.proofs.iter().enumerate() {
            if proof.is_some()
                && !layout.successors[shard]
                    .as_ref()
                    .is_some_and(|s| s.progressive)
            {
                return Err(Error::corrupt(
                    "progressive coverage proof without an active progressive successor",
                ));
            }
        }
        // The previous process might have seen an error between rename and the
        // directory sync. Reestablish both barriers before serving or discarding a temp.
        for file in [LAYOUT, CONTROL] {
            stabilize_manifest(&fs, &root.join(file))
                .map_err(local_error("stabilize shard control file"))?;
        }
        match fs.unlink(&root.join(CONTROL_TMP)) {
            Ok(()) => fs
                .sync_dir(&root)
                .map_err(local_error("sync shard directory"))?,
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(Error::io("remove unused shard control temp", e)),
        }
        let members = std::array::from_fn(|shard| {
            if let Some(successor) = layout.successors[shard].as_ref().filter(|s| s.progressive) {
                return progressive::open_members(&root, successor, control);
            }
            match open_pair(&root, &layout, shard, control, StoreConfig::default()) {
                Ok(pair) => Members::LegacyPair(pair),
                Err(error) => Members::Rejected(error),
            }
        });
        for (shard, members) in members.iter().enumerate() {
            if let Members::Rejected(error) | Members::Solo { offline: error, .. } = members {
                eprintln!("hourwing: shard {shard} unavailable: {error}");
            }
        }
        Ok(Self {
            root,
            fs,
            layout,
            members,
            coverage: RwLock::new(Coverage {
                control,
                poisoned: false,
                #[cfg(debug_assertions)]
                fault_after: std::env::var("HOURWING_TEST_SHARD_FAIL_AFTER_REPLICA")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .filter(|n| (1..=8).contains(n)),
            }),
            metadata_agreement: Default::default(),
            _lock: lock,
        })
    }

    fn available_pair(&self, shard: usize) -> Result<&LocalPair, Error> {
        let pair = match &self.members[shard] {
            Members::LegacyPair(pair) => pair,
            Members::ProgressivePair { pair, directories } => {
                let successor = self
                    .progressive_successor(shard)
                    .expect("active progressive pair");
                for (role, directory) in [ReplicaRole::Primary, ReplicaRole::Secondary]
                    .into_iter()
                    .zip(directories)
                {
                    progressive::check_member_directory(&self.root, successor, role, *directory)
                        .map_err(|(_, error)| {
                            unavailable(format!("shard {shard} unavailable: {error}"))
                        })?;
                }
                pair
            }
            Members::Rejected(error) | Members::Solo { offline: error, .. } => {
                return Err(unavailable(format!("shard {shard} unavailable: {error}")));
            }
        };
        for store in [&pair.primary, &pair.secondary] {
            store
                .check_stream_epoch(pair.install.stream, pair.install.epoch)
                .map_err(|error| unavailable(format!("shard {shard} unavailable: {error}")))?;
        }
        Ok(pair)
    }

    /// Runs a read or captures immutable shard views while writes are excluded.
    /// The supplied Store references only live for the duration of the closure.
    pub fn with_committed<T, E>(
        &self,
        read: impl FnOnce([&Disk; 2]) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        self.with_read_windows(&[i64::MIN..=i64::MAX], read)
    }

    /// Runs a read or captures immutable views while excluding shard writes.
    /// Replicas are ordered by shard, then primary and secondary.
    /// A progressive secondary may still have gaps. Use `with_read_windows` for data reads.
    /// To scan outside the coverage lock, return the captured views from the closure.
    pub fn with_committed_replicas<T, E>(
        &self,
        read: impl FnOnce([[&Disk; 2]; 2]) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        self.with_committed_coverage(|replicas, _| read(replicas))
    }

    fn with_committed_coverage<T, E>(
        &self,
        read: impl FnOnce([[&Disk; 2]; 2], Control) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<Error>,
    {
        let coverage = self.coverage.read().map_err(|_| Error::Closed)?;
        coverage.check_committed()?;
        let [left, right] = [self.available_pair(0)?, self.available_pair(1)?];
        for (shard, pair) in [left, right].into_iter().enumerate() {
            if let Some(successor) = self.progressive_successor(shard) {
                progressive::validate_pair(pair, successor, coverage.control)?;
            }
        }
        read(
            [
                [&left.primary, &left.secondary],
                [&right.primary, &right.secondary],
            ],
            coverage.control,
        )
    }

    fn publish(&self, coverage: &mut Coverage, next: Control) -> Result<(), Error> {
        if let Err(error) = save_control(&self.fs, &self.root, next) {
            coverage.poisoned = true;
            return Err(error);
        }
        coverage.control = next;
        Ok(())
    }

    pub fn write<'a>(
        &self,
        protocol: WriteProtocol,
        raw: &'a [u8],
        mut metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
    ) -> Result<(usize, usize), Error> {
        if raw.len() > MAX_APPEND {
            return Err(Error::invalid(
                "two-shard Remote Write is limited to 1 MiB of decoded protobuf",
            ));
        }
        let mut updates = Updates::default();
        let mut batches = partition(
            protocol,
            raw,
            Some(&mut |record| {
                updates.push(record);
                if let Some(visit) = &mut metadata {
                    visit(record);
                }
            }),
        )?;
        let floats = batches
            .iter()
            .map(|batch| batch.samples.len())
            .sum::<usize>();
        let rows = batches.iter().map(Batch::n_samples).sum::<usize>();
        let digest = fingerprint(protocol, raw);
        let mut coverage = self.coverage.write().map_err(|_| Error::Closed)?;
        if coverage.poisoned {
            return Err(unavailable(
                "shard coverage publication failed; restart required",
            ));
        }
        if coverage
            .control
            .pending
            .is_some_and(|pending| pending != digest)
        {
            return Err(unavailable(
                "retry the incomplete Remote Write request before sending another",
            ));
        }
        let retrying = coverage.control.pending.is_some();
        let (metadata, metadata_bytes) = self.prepare_metadata(&updates, coverage.control)?;
        let prepare_if_touched = |shard: usize| {
            if batches[shard].n_samples() == 0 {
                return Ok(None);
            }
            let pair = self.available_pair(shard)?;
            if let Some(successor) = self.progressive_successor(shard) {
                progressive::validate_pair(pair, successor, coverage.control)?;
            }
            if self.layout.successors[shard]
                .as_ref()
                .is_some_and(|successor| successor.covered.contains(&digest))
            {
                return Ok(None);
            }
            Ok::<_, Error>(Some((pair, pair.preflight(digest)?)))
        };
        let ready = [prepare_if_touched(0)?, prepare_if_touched(1)?];
        if !retrying && ready.iter().all(Option::is_none) && metadata.iter().all(Updates::is_empty)
        {
            return Ok((floats, rows - floats));
        }
        let mut next = coverage.control;
        if next.pending.is_none() {
            next.pending = Some(digest);
            self.publish(&mut coverage, next)?;
        }

        let touched: [bool; 2] = std::array::from_fn(|shard| {
            ready[shard].is_some()
                || !metadata[shard].is_empty()
                || metadata_bytes[shard] != coverage.control.metadata_bytes[shard]
        });
        let payload = Bytes::copy_from_slice(raw);
        #[cfg(debug_assertions)]
        let mut persisted = 0;
        let after_durable = || {
            #[cfg(debug_assertions)]
            {
                persisted += 1;
                if coverage.fault_after == Some(persisted) {
                    coverage.fault_after = None;
                    return Err(unavailable("test fault after durable replica"));
                }
            }
            Ok(())
        };
        let mut after_durable = after_durable;
        for (shard, prepared) in ready.into_iter().enumerate() {
            if let Some((pair, prepared)) = prepared {
                if self.progressive_successor(shard).is_some() {
                    self.available_pair(shard)?;
                }
                if prepared.latest {
                    next.committed[shard] = Some(digest);
                }
                let batch = BatchId {
                    ingress: pair.install.primary.instance,
                    sequence: request_sequence(digest),
                    protocol,
                    payload: payload.clone(),
                };
                pair.write(&batch, prepared, &mut batches[shard], &mut after_durable)
                    .map_err(|error| {
                        unavailable(format!("shard {shard} write incomplete: {error}"))
                    })?;
            }
        }
        for (shard, updates) in metadata.iter().enumerate() {
            if !updates.is_empty() {
                let pair = self.available_pair(shard)?;
                for store in [&pair.primary, &pair.secondary] {
                    store.record_metric_metadata(updates).map_err(|error| {
                        unavailable(format!("shard {shard} metadata write incomplete: {error}"))
                    })?;
                    after_durable()?;
                }
            }
        }
        next.metadata_bytes = metadata_bytes;
        next.pending = None;
        for (shard, touched) in touched.into_iter().enumerate() {
            if let Some(successor) = self.progressive_successor(shard).filter(|_| touched) {
                let pair = self.available_pair(shard)?;
                next.proofs[shard] = Some(progressive::prove_pair(pair, successor, next)?);
            }
        }
        self.publish(&mut coverage, next)?;
        Ok((floats, rows - floats))
    }

    pub fn close(&self) -> Result<(), Error> {
        let mut result = Ok(());
        for (shard, members) in self.members.iter().enumerate() {
            let close_progressive = |disk: &Disk, role, directory| {
                // A closing Store may checkpoint. Never write that checkpoint to
                // a replacement directory or to an unmounted member's path.
                let successor = self
                    .progressive_successor(shard)
                    .expect("active progressive member");
                progressive::check_member_directory(&self.root, successor, role, directory)
                    .map_err(|(_, error)| error)?;
                disk.close()
            };
            match members {
                Members::LegacyPair(pair) => {
                    result = result.and(pair.primary.close());
                    result = result.and(pair.secondary.close());
                }
                Members::ProgressivePair {
                    pair,
                    directories: [b, c],
                } => {
                    result = result.and(close_progressive(&pair.primary, ReplicaRole::Primary, *b));
                    result = result.and(close_progressive(
                        &pair.secondary,
                        ReplicaRole::Secondary,
                        *c,
                    ));
                }
                Members::Solo {
                    disk,
                    role,
                    directory,
                    ..
                } => {
                    result = result.and(close_progressive(disk, *role, *directory));
                }
                Members::Rejected(_) => {}
            }
        }
        result
    }
}

fn slot_for(labels: &[Label<'_>]) -> usize {
    (hash_128(labels.iter().copied()) % SLOT_COUNT as u128) as usize
}

fn shard_for(labels: &[Label<'_>]) -> usize {
    usize::from(slot_for(labels) >= SHARD_SPLIT)
}

pub(crate) fn partition<'a>(
    protocol: WriteProtocol,
    raw: &'a [u8],
    metadata: Option<&mut dyn FnMut(MetricMetadata<'a>)>,
) -> Result<[Batch<'a>; 2], Error> {
    let mut batches = [Batch::default(), Batch::default()];
    let mut labels = Vec::new();
    // Upper bound on the WAL header, encoded replica key, and row count.
    let mut wal_sizes = [BODY_HEADER_LEN + 8 * 10 + 32 + 10; 2];
    visit_write_request(protocol, raw, metadata, |series, _| {
        labels.clear();
        labels.extend(
            series
                .labels
                .iter()
                .filter(|l| !l.value.is_empty())
                .map(|l| (l.name, l.value)),
        );
        canonicalize_slice(&mut labels)
            .map_err(|_| ProtoError("invalid or duplicate shard series labels"))?;
        let shard = shard_for(&labels);
        let batch = &mut batches[shard];
        let rows = series.samples.len() + series.histograms.len();
        if batch.n_samples() + rows > MAX_SAMPLES_PER_FRAME {
            return Err(ProtoError("shard rows exceed one WAL frame"));
        }
        // Typed rows use at most 37 fixed bytes and varints per float. A
        // histogram row uses at most 29 bytes beyond its encoded histogram.
        let histograms = series
            .histograms
            .iter()
            .map(|(timestamp, h)| 29 + histogram::sample_len(*timestamp, h));
        wal_sizes[shard] += 37 * series.samples.len() + histograms.sum::<usize>();
        if wal_sizes[shard] > MAX_FORMAT_BODY {
            return Err(ProtoError("shard samples exceed one WAL frame"));
        }
        push_write_series(
            batch,
            labels.iter().copied(),
            &series.samples,
            &mut series.histograms,
            &series.start_timestamps,
            protocol,
        )
    })?;
    Ok(batches)
}

#[cfg(test)]
mod tests;

#[test]
fn fence_shard_requires_committed_metadata_and_accepts_a_zero_sample_cut() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    ShardSet::initialize(&root).unwrap();
    let shard = 0;
    let floor = EPOCH + 1;
    let shards = ShardSet::open(&root).unwrap();
    assert!(ShardSet::fence_secondary(&root, shard, floor).is_err());
    // RW1 WriteRequest.metadata with family route_0 and gauge type.
    let raw = b"\x1a\x0b\x08\x02\x12\x07route_0";
    assert_eq!(shard_for(&[(b"__name__", b"route_0")]), shard);
    // Both metadata copies reach disk, but ingress has not committed the request.
    #[cfg(debug_assertions)]
    {
        shards.coverage.write().unwrap().fault_after = Some(2);
        assert!(shards.write(WriteProtocol::V1, raw, None).is_err());
        assert!(
            shards
                .available_pair(shard)
                .unwrap()
                .secondary
                .metric_metadata()
                .unwrap()
                .bytes()
                > 0
        );
        shards.close().unwrap();
        drop(shards);
        let error = ShardSet::fence_secondary(&root, shard, floor).unwrap_err();
        assert!(error.to_string().contains("pending request"));
    }
    #[cfg(debug_assertions)]
    let shards = ShardSet::open(&root).unwrap();
    assert_eq!(shards.write(WriteProtocol::V1, raw, None).unwrap(), (0, 0));
    shards.close().unwrap();
    drop(shards);

    let fs = RealFs::default();
    let control = read_control(&fs, &root).unwrap();
    let path = disk_path(&root, shard, ReplicaRole::Secondary);
    let old = installation(shard, read_layout(&fs, &root).unwrap().ids)
        .enrollment(ReplicaRole::Secondary);
    assert!(crate::fence::fixed_secondary(&path, old, floor)
        .unwrap_err()
        .to_string()
        .contains("--shard-dir"));
    let mut mismatched = control;
    mismatched.metadata_bytes[shard] = 0;
    save_control(&fs, &root, mismatched).unwrap();
    assert!(ShardSet::fence_secondary(&root, shard, floor)
        .unwrap_err()
        .to_string()
        .contains("metadata byte count"));
    mismatched = control;
    mismatched.committed[shard] = Some([7; 32]);
    save_control(&fs, &root, mismatched).unwrap();
    assert!(ShardSet::fence_secondary(&root, shard, floor)
        .unwrap_err()
        .to_string()
        .contains("sample fingerprint"));
    save_control(&fs, &root, control).unwrap();

    let proof = ShardSet::fence_secondary(&root, shard, floor).unwrap();
    assert_eq!(proof["replay_from"], 0);
    assert_eq!(proof["durable_exclusive"], 1);
    assert_eq!(proof["metadata_bytes"], control.metadata_bytes[shard]);
    assert_eq!(proof["receipts"], json!([]));
    assert!(proof["committed_sample_sha256"].is_null());
    assert_eq!(
        ShardSet::fence_secondary(&root, shard, floor).unwrap(),
        proof
    );
    let old_primary = installation(shard, read_layout(&fs, &root).unwrap().ids);
    let primary = open_disk(
        &root,
        old_primary,
        ReplicaRole::Primary,
        StoreConfig {
            background: false,
            ..StoreConfig::default()
        },
    )
    .unwrap();
    primary.check_stream_epoch(shard as u32, EPOCH).unwrap();
}

#[test]
fn committed_replica_views_keep_their_cut_and_validate_both_roles() {
    use hourwing_remote::{encode_series, Sample};

    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("fixed");
    ShardSet::initialize(&root).unwrap();
    let shards = ShardSet::open(&root).unwrap();
    let [first_primary, first_secondary, second_primary, second_secondary] =
        read_layout(&shards.fs, &root).unwrap().ids;
    let metrics = [b"route_0".as_slice(), b"route_1".as_slice()];
    let write = |timestamp| {
        let mut raw = Vec::new();
        for metric in metrics {
            encode_series(
                &mut raw,
                &[(b"__name__", metric)],
                &[Sample {
                    timestamp,
                    value: 1.0,
                }],
            );
        }
        assert_eq!(shards.write(WriteProtocol::V1, &raw, None).unwrap(), (2, 0));
    };

    write(10);
    let views = shards
        .with_committed_replicas::<_, Box<dyn std::error::Error>>(|replicas| {
            assert_eq!(
                replicas.map(|pair| pair.map(Disk::store_id)),
                [
                    [first_primary, first_secondary],
                    [second_primary, second_secondary]
                ]
            );
            Ok(replicas.map(|pair| pair.map(Disk::read_view)))
        })
        .unwrap();
    write(20);
    for (pair, metric) in views.iter().zip(metrics) {
        for view in pair {
            let status = view.head_status();
            assert_eq!((status.min_time, status.max_time), (10, 10));
            assert_eq!(status.num_series, 1);
            assert_eq!(status.posting_count(b"__name__", metric), 1);
        }
    }

    shards.coverage.write().unwrap().control.pending = Some([0; 32]);
    let blocked = || shards.with_committed_replicas::<(), Error>(|_| unreachable!());
    assert!(blocked()
        .unwrap_err()
        .to_string()
        .contains("needs recovery"));
    shards.coverage.write().unwrap().control.pending = None;

    shards
        .available_pair(1)
        .unwrap()
        .secondary
        .fence_stream(1, EPOCH + 1)
        .unwrap();
    assert!(blocked()
        .unwrap_err()
        .to_string()
        .contains("shard 1 unavailable"));
    shards.close().unwrap();
}

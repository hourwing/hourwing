use super::archive::{self, RawName};
use super::*;
use crate::replica::{identity, Installation, Member as NativeMember};
use crate::shards::{metadata, partition};
use hourwing_engine::metric_metadata::{record_bytes, Updates};
use hourwing_engine::replica_batch::ReplicaReceipt;
use hourwing_engine::store::{Batch, ReplicaRole, StoreConfig};
use hourwing_faultfs::{
    protocol::{atomic_replace, ensure_dir_durable},
    read_exact_at, Fs,
};
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;

pub(super) const RAW: &str = "raw";
pub(super) const RAW_TMP: &str = "raw.tmp";

/// A running member keeps WAL file descriptors open. Its directory names must
/// still resolve to the disks that those descriptors were opened against.
#[derive(Clone)]
pub(super) struct BoundDirectories(Vec<(PathBuf, (u64, u64))>);

impl BoundDirectories {
    pub(super) fn capture(root: &Path) -> Result<Self> {
        let mut paths = vec![root.to_owned(), root.join(RAW)];
        for shard in 0..2 {
            let path = store_path(root, shard);
            paths.extend([path.join("wal"), path.join("data"), path]);
        }
        let mut bindings = Vec::with_capacity(paths.len());
        for path in paths {
            let id = Self::identity(&path)?;
            bindings.push((path, id));
        }
        let mut directories = Self(bindings);
        match fs::symlink_metadata(root.join(log::DIR)) {
            Ok(_) => directories.bind_log(root)?,
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(io("stat cluster log directory")(error)),
        }
        Ok(directories)
    }

    fn bind_log(&mut self, root: &Path) -> Result<()> {
        let path = root.join(log::DIR);
        if !self.0.iter().any(|(known, _)| *known == path) {
            let id = Self::identity(&path)?;
            self.0.push((path, id));
        }
        Ok(())
    }

    fn identity(path: &Path) -> Result<(u64, u64)> {
        let meta = fs::symlink_metadata(path).map_err(io("stat mounted cluster directory"))?;
        if !meta.is_dir() {
            return Err(unavailable("expected a mounted cluster directory"));
        }
        Ok((meta.dev(), meta.ino()))
    }

    pub(super) fn verify(&self) -> Result<()> {
        for (path, expected) in &self.0 {
            if Self::identity(path)? != *expected {
                return Err(unavailable(
                    "cluster member disk changed; reopen to verify its contents",
                ));
            }
        }
        Ok(())
    }
}

pub(super) fn io(context: &'static str) -> impl FnOnce(std::io::Error) -> ClusterError {
    move |error| ClusterError::io(context, error)
}

pub(super) fn root_path(root: &Path) -> Result<PathBuf> {
    let name = root
        .file_name()
        .ok_or_else(|| ClusterError::invalid("expected a dedicated cluster root"))?;
    let parent = root
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent
        .canonicalize()
        .map_err(io("resolve cluster root parent"))?
        .join(name))
}

pub(super) fn check_directory(path: &Path) -> Result<()> {
    if !fs::symlink_metadata(path)
        .map_err(io("stat cluster directory"))?
        .is_dir()
    {
        return Err(ClusterError::corrupt("expected a fixed cluster directory"));
    }
    Ok(())
}

pub(super) fn check_file(path: &Path) -> Result<()> {
    if !fs::symlink_metadata(path)
        .map_err(io("stat cluster file"))?
        .is_file()
    {
        return Err(ClusterError::corrupt("expected a regular cluster file"));
    }
    Ok(())
}

fn lock(fs: &RealFs, root: &Path) -> Result<LockGuard> {
    fs.lock_exclusive(&root.join("LOCK"))
        .map_err(io("lock cluster member root"))
}

pub(super) fn store_path(root: &Path, shard: usize) -> PathBuf {
    root.join(format!("shard-{shard}"))
}

fn installation(config: ClusterConfig, shard: usize) -> Installation {
    let native = |member: Member| NativeMember {
        instance: crate::receipts::Instance {
            node: member.index() as u64 + 1,
            incarnation: config.cluster_id,
        },
        store_id: config.store_ids[member.index()][shard],
    };
    let (replica, epoch) = if config.member == Member::C {
        (Member::C, 2)
    } else {
        (Member::A, 1)
    };
    // These are the original physical enrollments. A may order epoch 3
    // while still appending to its AB installation, and C uses its existing
    // enrollment for either successor. In particular, an epoch-1 intent
    // keeps the same native key when its local coordinator changes epochs.
    Installation {
        stream: shard as u32,
        epoch,
        primary: native(Member::B),
        secondary: native(replica),
    }
}

fn role(config: ClusterConfig) -> ReplicaRole {
    if config.member == Member::B {
        ReplicaRole::Primary
    } else {
        ReplicaRole::Secondary
    }
}

pub(super) fn initialize(root: &Path, config: ClusterConfig) -> Result<()> {
    config.validate()?;
    let root = root_path(root)?;
    let fs = RealFs::default();
    ensure_dir_durable(&fs, &root).map_err(io("create durable cluster root"))?;
    check_directory(&root)?;
    let _lock = lock(&fs, &root)?;
    for entry in fs::read_dir(&root).map_err(io("list fresh cluster root"))? {
        let entry = entry.map_err(io("read fresh cluster root"))?;
        if entry.file_name() != "LOCK"
            || !entry
                .file_type()
                .map_err(io("stat cluster lock"))?
                .is_file()
        {
            return Err(ClusterError::invalid(
                "cluster initialization requires an empty root",
            ));
        }
    }
    ensure_dir_durable(&fs, &root.join(RAW)).map_err(io("create cluster raw archive"))?;
    log::prepare_directory(&fs, &root)?;
    for shard in 0..2 {
        let disk = Store::create_continuous_replica(
            RealFs::default(),
            &store_path(&root, shard),
            StoreConfig::default(),
            installation(config, shard).enrollment(role(config)),
        )?;
        disk.close()?;
    }
    let journal = Journal::new(config);
    log::publish(&fs, &root, &journal, journal.state(), None)?;
    Ok(())
}

fn open_disk(root: &Path, config: ClusterConfig, shard: usize) -> Result<Store<RealFs>> {
    let enrollment = installation(config, shard).enrollment(role(config));
    open_enrolled_disk(root, shard, enrollment)
}

pub(super) fn open_enrolled_disk(
    root: &Path,
    shard: usize,
    enrollment: hourwing_engine::store::ReplicaEnrollment,
) -> Result<Store<RealFs>> {
    let path = store_path(root, shard);
    check_directory(&path)?;
    for name in ["wal", "data"] {
        check_directory(&path.join(name))?;
    }
    for name in ["LOCK", "MANIFEST"] {
        check_file(&path.join(name))?;
    }
    let wal = fs::read_dir(path.join("wal")).map_err(io("list cluster Store WAL"))?;
    if wal.count() == 0 {
        return Err(ClusterError::corrupt("missing cluster Store WAL"));
    }
    let store = Store::open_continuous_replica(
        RealFs::default(),
        &path,
        StoreConfig::default(),
        enrollment,
    )?;
    let expected = match enrollment.role {
        ReplicaRole::Primary => enrollment.primary.store_id,
        ReplicaRole::Secondary => enrollment.secondary.store_id,
    };
    if store.store_id() != expected {
        return Err(ClusterError::corrupt("cluster Store identity mismatch"));
    }
    store.persisted_part_view().verify()?;
    Ok(store)
}

pub(super) fn open(root: &Path, config: ClusterConfig) -> Result<ClusterStore> {
    let root = root_path(root)?;
    check_directory(&root)?;
    let fs = RealFs::default();
    check_file(&root.join("LOCK"))?;
    let lock = lock(&fs, &root)?;
    for entry in fs::read_dir(&root).map_err(io("list cluster root"))? {
        let name = entry.map_err(io("read cluster root"))?.file_name();
        let native_entry = matches!(
            name.to_str(),
            Some("LOCK" | log::STATE | log::STATE_TMP | log::DIR | RAW | "shard-0" | "shard-1")
        );
        let history_entry =
            config.member == Member::C && super::history_disk::is_history_entry(&name);
        if !(native_entry || history_entry) {
            return Err(ClusterError::corrupt("unexpected entry in cluster root"));
        }
    }
    check_directory(&root.join(RAW))?;
    let mut directories = BoundDirectories::capture(&root)?;
    let journal = log::read(&fs, &root, config)?;
    let segment_tmp = log::check_staged(&fs, &root, &journal)?;
    // Older members reject this root entry before opening either native Store.
    // Publish that gate before upgrading the first Store, including on v1 roots.
    log::prepare_directory(&fs, &root)?;
    directories.bind_log(&root)?;
    directories.verify()?;
    let stores = [open_disk(&root, config, 0)?, open_disk(&root, config, 1)?];
    let catalogs = verify_disks(&fs, &root, &journal, &stores)?;
    clean_interrupted_publications(&fs, &root, &journal)?;
    if segment_tmp {
        log::clean_staged_temp(&fs, &root)?;
    }
    directories.verify()?;
    Ok(ClusterStore {
        root,
        directories,
        fs,
        stores,
        catalogs,
        journal,
        poisoned: false,
        history: None,
        certified_history: None,
        _lock: Arc::new(lock),
    })
}

pub(super) fn read_journal(root: &Path, config: ClusterConfig) -> Result<Journal> {
    log::read(&RealFs::default(), root, config)
}

pub(super) fn raw_name(sequence: u64) -> String {
    format!("{sequence:020}.pb")
}

pub(super) fn write_raw(fs: &RealFs, root: &Path, plan: &WritePlan, raw: &RawWrite) -> Result<()> {
    let archive = root.join(RAW);
    let path = archive.join(raw_name(plan.sequence));
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(io("check immutable cluster request")(error)),
        Ok(_) => {
            return Err(unavailable(
                "cluster archive sequence already exists; reopen to recover",
            ))
        }
    }
    atomic_replace(fs, &archive.join(RAW_TMP), &path, &raw.payload)
        .map_err(io("archive original cluster request"))
}

pub(super) fn read_raw(fs: &RealFs, root: &Path, plan: &WritePlan) -> Result<RawWrite> {
    archive::read_raw(fs, root, plan)
}

pub(super) fn read_bounded(file: &impl hourwing_faultfs::File, limit: usize) -> Result<Vec<u8>> {
    let len = file
        .metadata()
        .map_err(io("stat cluster durable file"))?
        .len;
    if len > limit as u64 {
        return Err(ClusterError::corrupt("oversized cluster durable file"));
    }
    let mut bytes = vec![0; len as usize];
    read_exact_at(file, &mut bytes, 0).map_err(io("read cluster durable file"))?;
    Ok(bytes)
}

fn clean_interrupted_publications(fs: &RealFs, root: &Path, journal: &Journal) -> Result<()> {
    let archive_dir = root.join(RAW);
    let next = journal.fence_at_head().sequence.checked_add(1);
    let committed = |sequence| {
        journal
            .committed(sequence)
            .is_some_and(|record| record.local(journal.config.member).is_some())
    };
    let mut interrupted = Vec::new();
    for entry in std::fs::read_dir(&archive_dir).map_err(io("list cluster raw archive"))? {
        let entry = entry.map_err(io("read cluster raw archive"))?;
        if !entry
            .file_type()
            .map_err(io("stat immutable cluster request"))?
            .is_file()
        {
            return Err(ClusterError::corrupt(
                "non-file in immutable cluster archive",
            ));
        }
        match archive::parse_name(&entry.file_name()) {
            Some(RawName::Loose(sequence))
                if committed(sequence)
                    || journal
                        .pending
                        .as_ref()
                        .is_some_and(|intent| intent.plan.sequence == sequence) => {}
            Some(RawName::Compressed(sequence) | RawName::Staged(sequence))
                if committed(sequence) => {}
            Some(RawName::WriteTemp) => interrupted.push(entry.path()),
            Some(RawName::Loose(sequence))
                if journal.pending.is_none() && next == Some(sequence) =>
            {
                interrupted.push(entry.path());
            }
            _ => {
                return Err(ClusterError::corrupt(
                    "unexpected immutable cluster request",
                ))
            }
        }
    }
    for path in interrupted {
        fs.unlink(&path)
            .map_err(io("remove interrupted raw publication"))?;
    }
    fs.sync_dir(&archive_dir)
        .map_err(io("stabilize cluster raw archive"))?;
    let tmp = root.join(log::STATE_TMP);
    match fs::symlink_metadata(&tmp) {
        Ok(meta) if meta.is_file() => {
            fs.unlink(&tmp)
                .map_err(io("remove interrupted journal publication"))?;
            fs.sync_dir(root).map_err(io("stabilize journal cleanup"))?;
        }
        Ok(_) => {
            return Err(ClusterError::corrupt(
                "invalid cluster journal temporary path",
            ))
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(io("check cluster journal temporary path")(error)),
    }
    Ok(())
}

pub(super) struct Decoded<'a> {
    pub(super) batches: [Batch<'a>; 2],
    metadata: Updates,
}

impl<'a> Decoded<'a> {
    pub fn new(raw: &'a RawWrite) -> Result<Self> {
        if raw.payload.len() > MAX_RAW_BYTES {
            return Err(ClusterError::invalid("cluster raw request exceeds 8 MiB"));
        }
        let mut metadata = Updates::default();
        let batches = partition(
            raw.protocol,
            &raw.payload,
            Some(&mut |record| metadata.push(record)),
        )?;
        Ok(Self { batches, metadata })
    }

    pub fn plan(
        &self,
        journal: &Journal,
        raw: &RawWrite,
        catalogs: &[Arc<Catalog>; 2],
    ) -> Result<WritePlan> {
        let head = journal.fence_at_head();
        let digest = fingerprint(raw.protocol, &raw.payload);
        let mut selections = self.select_metadata(catalogs)?.into_iter();
        let shards = std::array::from_fn(|shard| {
            let batch = &self.batches[shard];
            let floats = batch.samples.len();
            let mut input = ShardWrite {
                floats,
                histograms: batch.n_samples() - floats,
                metadata_indices: selections.next().expect("one metadata selection per shard"),
                digest: GENESIS,
            };
            input.digest = input.calculate_digest(shard, digest);
            input
        });
        Ok(WritePlan {
            layout: head.layout,
            epoch: journal.epoch,
            sequence: head
                .sequence
                .checked_add(1)
                .ok_or_else(|| unavailable("cluster sequence exhausted"))?,
            previous: head.chain,
            digest,
            protocol: raw.protocol,
            raw_len: raw.payload.len(),
            shards,
        })
    }

    pub fn check(&self, plan: &WritePlan, raw: &RawWrite) -> Result<()> {
        if plan.raw_len != raw.payload.len()
            || plan.protocol != raw.protocol
            || plan.digest != fingerprint(raw.protocol, &raw.payload)
        {
            return Err(unavailable("plan does not match original raw request"));
        }
        for (batch, shard) in self.batches.iter().zip(&plan.shards) {
            if shard.floats != batch.samples.len()
                || shard.histograms != batch.n_samples() - shard.floats
            {
                return Err(unavailable(
                    "shard row counts do not match original raw request",
                ));
            }
        }
        Ok(())
    }

    fn select_metadata(&self, catalogs: &[Arc<Catalog>; 2]) -> Result<[Vec<u16>; 2]> {
        let mut next = (*catalogs).clone();
        let mut remaining = metadata::remaining(next.each_ref().map(|catalog| catalog.bytes()))?;
        let mut indices = [Vec::new(), Vec::new()];
        for (ordinal, record) in self.metadata.iter().enumerate() {
            let shard = metadata::owner(record.family);
            if next[shard].can_admit(record, remaining) {
                indices[shard].push(u16::try_from(ordinal).expect("bounded metadata ordinal"));
                Arc::make_mut(&mut next[shard]).insert(record);
                remaining -= record_bytes(record);
            }
        }
        Ok(indices)
    }

    pub fn catalogs(
        &self,
        plan: &WritePlan,
        committed: &[Arc<Catalog>; 2],
        complete: bool,
    ) -> Result<([Arc<Catalog>; 2], [Updates; 2])> {
        let selected = plan.shards.each_ref().map(|shard| &shard.metadata_indices);
        if complete && self.select_metadata(committed)?.each_ref() != selected {
            return Err(unavailable(
                "metadata plan does not match the committed catalogs",
            ));
        }
        let mut next = (*committed).clone();
        let mut remaining = metadata::remaining(next.each_ref().map(|catalog| catalog.bytes()))?;
        let mut updates = [Updates::default(), Updates::default()];
        let records: Vec<_> = self.metadata.iter().collect();
        for (shard, selection) in selected.into_iter().enumerate() {
            for &ordinal in selection {
                let record = records
                    .get(usize::from(ordinal))
                    .copied()
                    .ok_or_else(|| unavailable("metadata plan references absent wire record"))?;
                if metadata::owner(record.family) != shard
                    || !next[shard].can_admit(record, remaining)
                {
                    return Err(unavailable("metadata plan does not fit its Store or shard"));
                }
                Arc::make_mut(&mut next[shard]).insert(record);
                updates[shard].push(record);
                remaining -= record_bytes(record);
            }
        }
        Ok((next, updates))
    }
}

pub(super) fn catalogs(stores: &[Store<RealFs>; 2]) -> Result<[Arc<Catalog>; 2]> {
    Ok([stores[0].metric_metadata()?, stores[1].metric_metadata()?])
}

pub(super) fn apply(
    node: &ClusterStore,
    plan: &WritePlan,
    decoded: &mut Decoded<'_>,
) -> Result<MemberReceipt> {
    let config = node.journal.config;
    let (expected, updates) = decoded.catalogs(plan, &node.catalogs, config.member != Member::C)?;
    let observed = catalogs(&node.stores)?;
    let mut lsns = [None, None];
    for shard in 0..2 {
        if observed[shard] != node.catalogs[shard] && observed[shard] != expected[shard] {
            return Err(ClusterError::corrupt(
                "partial local metadata does not match the intent",
            ));
        }
    }
    for shard in 0..2 {
        let store = &node.stores[shard];
        let batch = &mut decoded.batches[shard];
        if batch.n_samples() != 0 {
            let install = installation(config, shard);
            let batch_key = identity(install, plan.sequence, plan.shards[shard].digest);
            let lsn = store.ingest_replica(batch, batch_key)?;
            store.wait_durable(lsn)?;
            store.check_stream_epoch(install.stream, install.epoch)?;
            lsns[shard] = Some(lsn);
        }
        store.record_metric_metadata(&updates[shard])?;
        if store.metric_metadata()? != expected[shard] {
            return Err(ClusterError::corrupt(
                "Store metadata did not reach the planned catalog cut",
            ));
        }
    }
    let receipt = MemberReceipt {
        member: config.member,
        epoch: plan.epoch,
        sequence: plan.sequence,
        digest: plan.digest,
        shards: std::array::from_fn(|shard| ShardReceipt {
            store_id: node.stores[shard].store_id(),
            last_lsn: lsns[shard],
            durable_exclusive: lsns[shard].map(|lsn| lsn + 1),
            metadata_bytes: expected[shard].bytes(),
            metadata_digest: metadata::fingerprint(&expected[shard]),
            shard_digest: plan.shards[shard].digest,
        }),
    };
    node.journal.check_receipt(plan, &receipt, config.member)?;
    Ok(receipt)
}

fn verify_disks(
    fs: &RealFs,
    root: &Path,
    journal: &Journal,
    stores: &[Store<RealFs>; 2],
) -> Result<[Arc<Catalog>; 2]> {
    let config = journal.config;
    let complete = config.member != Member::C;
    let mut committed = [Arc::new(Catalog::default()), Arc::new(Catalog::default())];
    let mut native = [Vec::<ReplicaReceipt>::new(), Vec::new()];
    for record in journal.iter() {
        if let Some(local) = record.local(config.member) {
            let plan = &record.plan;
            let raw = read_raw(fs, root, plan)?;
            let decoded = Decoded::new(&raw)?;
            decoded.check(plan, &raw)?;
            committed = decoded.catalogs(plan, &committed, complete)?.0;
            validate_local_catalogs(&committed, local)?;
            extend_native(config, &mut native, plan, local);
        }
    }
    let pending = if let Some(intent) = &journal.pending {
        let raw = read_raw(fs, root, &intent.plan)?;
        let decoded = Decoded::new(&raw)?;
        decoded.check(&intent.plan, &raw)?;
        let projected = decoded.catalogs(&intent.plan, &committed, complete)?.0;
        if let Some(local) = &intent.local {
            validate_local_catalogs(&projected, local)?;
            extend_native(config, &mut native, &intent.plan, local);
        }
        Some(projected)
    } else {
        None
    };

    for (shard, store) in stores.iter().enumerate() {
        let unresolved = journal
            .pending
            .as_ref()
            .filter(|intent| intent.local.is_none());
        let allowed = unresolved
            .filter(|intent| {
                let spec = &intent.plan.shards[shard];
                spec.floats != 0 || spec.histograms != 0
            })
            .map(|intent| {
                identity(
                    installation(config, shard),
                    intent.plan.sequence,
                    intent.plan.shards[shard].digest,
                )
            });
        let history = store.replica_receipts()?;
        if !history.starts_with(&native[shard]) {
            return Err(ClusterError::corrupt(
                "native Store is missing committed WAL receipts",
            ));
        }
        let tail = &history[native[shard].len()..];
        match tail {
            [] => {}
            [entry] if Some(entry.batch) == allowed => {}
            _ => {
                return Err(ClusterError::corrupt(
                    "native Store has unexpected WAL coverage",
                ))
            }
        }
        let actual = store.metric_metadata()?;
        let valid = if let Some(projected) = &pending {
            let may_have_applied = allowed.is_none() || !tail.is_empty();
            *actual == *projected[shard] && may_have_applied
                || (unresolved.is_some() && *actual == *committed[shard])
        } else {
            actual == committed[shard]
        };
        if !valid {
            return Err(ClusterError::corrupt(
                "native Store metadata disagrees with durable coverage",
            ));
        }
    }
    Ok(committed)
}

pub(super) fn validate_local_catalogs(
    catalogs: &[Arc<Catalog>; 2],
    local: &MemberReceipt,
) -> Result<()> {
    for (catalog, receipt) in catalogs.iter().zip(&local.shards) {
        if catalog.bytes() != receipt.metadata_bytes
            || metadata::fingerprint(catalog) != receipt.metadata_digest
        {
            return Err(ClusterError::corrupt(
                "archived request disagrees with local metadata receipt",
            ));
        }
    }
    Ok(())
}

fn extend_native(
    config: ClusterConfig,
    native: &mut [Vec<ReplicaReceipt>; 2],
    plan: &WritePlan,
    local: &MemberReceipt,
) {
    for (shard, evidence) in local.shards.iter().enumerate() {
        if let Some(last_lsn) = evidence.last_lsn {
            let batch = identity(
                installation(config, shard),
                plan.sequence,
                plan.shards[shard].digest,
            );
            native[shard].push(ReplicaReceipt { batch, last_lsn });
        }
    }
}

#[cfg(test)]
pub(super) fn test_only_append_first(
    node: &ClusterStore,
    plan: &WritePlan,
    decoded: &mut Decoded<'_>,
) -> u64 {
    let store = &node.stores[0];
    let install = installation(node.journal.config, 0);
    let batch = identity(install, plan.sequence, plan.shards[0].digest);
    let lsn = store
        .ingest_replica(&mut decoded.batches[0], batch)
        .unwrap();
    store.wait_durable(lsn).unwrap();
    lsn
}

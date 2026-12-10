use super::*;
use crate::replica::{identity, Installation, Member as NativeMember};
use archive::RawName;
use disk::{io, BoundDirectories};
use hourwing_engine::metric_metadata::Updates;
use hourwing_engine::replica_batch::ReplicaBatch;
use hourwing_engine::store::{ReplicaRole, StoreConfig};
use hourwing_faultfs::{
    protocol::{atomic_replace, ensure_dir_durable},
    File as _, Fs, Open,
};
use std::ffi::OsStr;
use std::fs;
use std::io::ErrorKind;

const HISTORY: &str = "history-v1";
const STAGING: &str = ".history-v1.tmp";
const PROGRESS: &str = "progress.json";
const PROGRESS_TMP: &str = "progress.tmp";
const MAX_PROGRESS_BYTES: usize = 4096;

pub(super) fn is_history_entry(name: &OsStr) -> bool {
    name == HISTORY || name == STAGING
}

fn installation(config: ClusterConfig, shard: usize) -> Installation {
    let member = |node: u8| {
        let digest = hash(
            b"hourwing-cluster-history-store-v1",
            &[&config.layout(), &[shard as u8, node]],
        );
        NativeMember {
            instance: crate::receipts::Instance {
                node: u64::from(node),
                incarnation: config.cluster_id,
            },
            store_id: u64::from_be_bytes(digest[..8].try_into().expect("eight bytes")),
        }
    };
    Installation {
        stream: shard as u32,
        epoch: 1,
        primary: member(3),
        secondary: member(2),
    }
}

pub(super) fn store_ids(config: ClusterConfig) -> [u64; 2] {
    std::array::from_fn(|shard| installation(config, shard).primary.store_id)
}

fn batch(config: ClusterConfig, plan: &WritePlan, shard: usize) -> Option<ReplicaBatch> {
    let input = &plan.shards[shard];
    (input.floats != 0 || input.histograms != 0)
        .then(|| identity(installation(config, shard), plan.sequence, input.digest))
}

fn exists_directory(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => Ok(true),
        Ok(_) => Err(ClusterError::corrupt("invalid history repair directory")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io("inspect history repair directory")(error)),
    }
}

fn commit_cut(record: &CommitRecord) -> Fence {
    Fence {
        layout: record.plan.layout,
        sequence: record.plan.sequence,
        chain: record.chain,
        target_epoch: bc_epoch(),
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    layout: Digest,
    fence: Option<Fence>,
    pub through_sequence: u64,
    pub through_chain: Digest,
    pending: Option<Fence>,
    // Logical size of the applied prefix, recomputed from the journal on reopen.
    input_bytes: u64,
    pub sample_watermarks: [Option<u64>; 2],
    pub started_unix_ms: Option<u64>,
    pub first_installed_unix_ms: Option<u64>,
    pub last_installed_unix_ms: Option<u64>,
    pub completed_unix_ms: Option<u64>,
}

impl Progress {
    fn new(config: ClusterConfig) -> Self {
        Self {
            layout: config.layout(),
            fence: None,
            through_sequence: 0,
            through_chain: GENESIS,
            pending: None,
            input_bytes: 0,
            sample_watermarks: [None; 2],
            started_unix_ms: None,
            first_installed_unix_ms: None,
            last_installed_unix_ms: None,
            completed_unix_ms: None,
        }
    }

    pub(super) fn covers(&self, fence: &Fence, head: &Fence) -> bool {
        self.layout == head.layout
            && (self.fence.as_ref() == Some(fence) || (self.fence.is_none() && fence.sequence == 0))
            && self.through_sequence == head.sequence
            && self.through_chain == head.chain
            && self.pending.is_none()
    }

    pub(super) fn pending_plan<'a>(&self, journal: &'a Journal) -> Option<&'a WritePlan> {
        self.pending.as_ref().map(|intent| {
            &journal
                .committed(intent.sequence)
                .expect("validated history intent")
                .plan
        })
    }

    pub(super) fn validate(&self, journal: &Journal) -> Result<()> {
        let head = journal.fence_at_head();
        let through = self.through_sequence;
        if self.layout != head.layout
            || through > head.sequence
            || self.through_chain != journal.committed(through).map_or(GENESIS, |r| r.chain)
            || match &self.fence {
                Some(fence) => {
                    journal.epoch != fence.target_epoch || journal.fence.as_ref() != Some(fence)
                }
                None => through != 0 || self.pending.is_some(),
            }
        {
            return Err(ClusterError::corrupt(
                "history progress has a stale or different fence",
            ));
        }
        let bytes = journal
            .history_totals(through)
            .ok_or_else(|| ClusterError::corrupt("history progress exceeds the commit head"))?
            .raw_bytes;
        let pending_bytes = match &self.pending {
            Some(pending) => {
                journal
                    .committed(through + 1)
                    .filter(|record| commit_cut(record) == *pending)
                    .ok_or_else(|| {
                        ClusterError::corrupt("history intent is outside the committed prefix")
                    })?
                    .plan
                    .raw_len as u64
            }
            None => 0,
        };
        if self.input_bytes != bytes || bytes + pending_bytes > MAX_LOGICAL_ARCHIVE_BYTES {
            return Err(ClusterError::corrupt(
                "history input exceeds committed archive limits",
            ));
        }

        let ab = self.fence.as_ref().map_or(0, |fence| fence.sequence);
        let started = self.started_unix_ms;
        let first = self.first_installed_unix_ms;
        let last = self.last_installed_unix_ms;
        let done = self.completed_unix_ms;
        let has_installed_ab = through.min(ab) > 0;
        if first.is_some() != has_installed_ab
            || last.is_some() != has_installed_ab
            || started.is_some() != (has_installed_ab || (ab > 0 && self.pending.is_some()))
            || done.is_some() != (ab > 0 && through >= ab)
            || (has_installed_ab && !(started <= first && first <= last))
            || (done.is_some() && done != last)
        {
            return Err(ClusterError::corrupt(
                "history progress has inconsistent install timing",
            ));
        }
        Ok(())
    }
}

fn read_progress(fs: &RealFs, root: &Path) -> Result<Progress> {
    let path = root.join(PROGRESS);
    disk::check_file(&path)?;
    let file = fs
        .open(&path, Open::READ)
        .map_err(io("open history repair progress"))?;
    let bytes = disk::read_bounded(&file, MAX_PROGRESS_BYTES)?;
    let progress = serde_json::from_slice(&bytes).map_err(|error| {
        ClusterError::corrupt(format!("invalid history repair progress: {error}"))
    })?;
    file.sync_all()
        .map_err(io("stabilize history repair progress"))?;
    fs.sync_dir(root)
        .map_err(io("stabilize history repair progress name"))?;
    Ok(progress)
}

fn write_progress(fs: &RealFs, root: &Path, progress: &Progress) -> Result<()> {
    let bytes = serde_json::to_vec(progress).expect("fixed history progress structure");
    atomic_replace(fs, &root.join(PROGRESS_TMP), &root.join(PROGRESS), &bytes)
        .map_err(io("publish history repair progress"))
}

pub(super) fn progress_at(root: &Path) -> Result<Option<Progress>> {
    let path = root.join(HISTORY);
    if !exists_directory(&path)? {
        return Ok(None);
    }
    read_progress(&RealFs::default(), &path).map(Some)
}

pub(super) struct Projection {
    root: PathBuf,
    config: ClusterConfig,
    directories: BoundDirectories,
    fs: RealFs,
    pub stores: [Store<RealFs>; 2],
    catalogs: [Arc<Catalog>; 2],
    pub progress: Progress,
    pub failed: bool,
}

impl Projection {
    pub fn open_or_create(node: &Path, journal: &Journal) -> Result<Self> {
        let root = node.join(HISTORY);
        let staging = node.join(STAGING);
        let fs = RealFs::default();
        let exists = exists_directory(&root)?;
        if exists_directory(&staging)? {
            if exists {
                return Err(ClusterError::corrupt(
                    "unexpected history installation staging directory",
                ));
            }
            std::fs::remove_dir_all(&staging)
                .map_err(io("remove interrupted history initialization"))?;
            fs.sync_dir(node)
                .map_err(io("stabilize history staging cleanup"))?;
        }
        let config = journal.config;
        if !exists {
            Self::create(&fs, &staging, config)?;
            std::fs::rename(&staging, &root).map_err(io("install history Store directories"))?;
            fs.sync_dir(node)
                .map_err(io("stabilize history Store installation"))?;
        }
        let mut projection = Self::open(node, journal)?;
        if let Some(intent) = &projection.progress.pending {
            let record = journal
                .committed(intent.sequence)
                .expect("validated intent");
            let archive = if record.plan.epoch == 1 {
                &projection.root
            } else {
                node
            };
            let raw = disk::read_raw(&projection.fs, archive, &record.plan)?;
            let mut decoded = Decoded::new(&raw)?;
            decoded.check(&record.plan, &raw)?;
            let fence = projection
                .progress
                .fence
                .clone()
                .expect("intent has a fence");
            projection.install(&fence, record, &raw, &mut decoded, history::now_ms())?;
        }
        Ok(projection)
    }

    /// Validate an existing projection without creating one or resuming a pending install.
    pub(super) fn open_existing(node: &Path, journal: &Journal) -> Result<Option<Self>> {
        let exists = exists_directory(&node.join(HISTORY))?;
        let staging = exists_directory(&node.join(STAGING))?;
        if exists && staging {
            return Err(ClusterError::corrupt(
                "unexpected history installation staging directory",
            ));
        }
        exists.then(|| Self::open(node, journal)).transpose()
    }

    fn open(node: &Path, journal: &Journal) -> Result<Self> {
        let root = node.join(HISTORY);
        let fs = RealFs::default();
        let config = journal.config;
        let progress = read_progress(&fs, &root)?;
        progress.validate(journal)?;
        let directories = BoundDirectories::capture(&root)?;
        let stores = [
            disk::open_enrolled_disk(
                &root,
                0,
                installation(config, 0).enrollment(ReplicaRole::Primary),
            )?,
            disk::open_enrolled_disk(
                &root,
                1,
                installation(config, 1).enrollment(ReplicaRole::Primary),
            )?,
        ];
        let catalogs = verify_stores(&fs, node, &root, journal, &progress, &stores)?;
        cleanup(&fs, &root, journal, &progress)?;
        directories.verify()?;
        Ok(Self {
            root,
            config,
            directories,
            fs,
            stores,
            catalogs,
            progress,
            failed: false,
        })
    }

    pub(super) fn archive_root(&self) -> &Path {
        &self.root
    }

    fn create(fs: &RealFs, staging: &Path, config: ClusterConfig) -> Result<()> {
        ensure_dir_durable(fs, staging)
            .map_err(io("create history installation staging directory"))?;
        ensure_dir_durable(fs, &staging.join(disk::RAW))
            .map_err(io("create history raw archive"))?;
        for shard in 0..2 {
            let contract = installation(config, shard).enrollment(ReplicaRole::Primary);
            let store = Store::create_continuous_replica(
                RealFs::default(),
                &disk::store_path(staging, shard),
                StoreConfig::default(),
                contract,
            )?;
            store.close()?;
        }
        write_progress(fs, staging, &Progress::new(config))
    }

    pub fn verify_ready(&self) -> Result<()> {
        if self.failed {
            return Err(unavailable(
                "history repair publication failed; reopen to recover",
            ));
        }
        self.directories.verify()?;
        if disk::catalogs(&self.stores)? != self.catalogs {
            return Err(ClusterError::corrupt(
                "history Store metadata differs from its published cut",
            ));
        }
        Ok(())
    }

    pub fn close(&self) -> Result<()> {
        self.directories.verify()?;
        self.stores[0].close().and(self.stores[1].close())
    }

    pub fn install(
        &mut self,
        fence: &Fence,
        record: &CommitRecord,
        raw: &RawWrite,
        decoded: &mut Decoded<'_>,
        started_unix_ms: u64,
    ) -> Result<()> {
        self.verify_directories()?;
        let plan = &record.plan;
        let expected_epoch = if plan.sequence <= fence.sequence {
            1
        } else {
            fence.target_epoch
        };
        if fence.layout != self.progress.layout
            || self
                .progress
                .fence
                .as_ref()
                .is_some_and(|bound| bound != fence)
            || plan.epoch != expected_epoch
            || (plan.sequence == fence.sequence && record.chain != fence.chain)
        {
            return Err(unavailable(
                "history record does not match the fixed AB fence",
            ));
        }
        if plan.sequence <= self.progress.through_sequence {
            if plan.epoch == 1 && disk::read_raw(&self.fs, &self.root, plan)? != *raw {
                return Err(ClusterError::corrupt(
                    "installed AB body differs on repair retry",
                ));
            }
            return Ok(());
        }
        if plan.sequence != self.progress.through_sequence + 1
            || plan.previous != self.progress.through_chain
            || self
                .progress
                .pending
                .as_ref()
                .is_some_and(|pending| *pending != commit_cut(record))
            || self.progress.input_bytes + plan.raw_len as u64 > MAX_LOGICAL_ARCHIVE_BYTES
        {
            return Err(unavailable(
                "history record does not extend the bounded repaired prefix",
            ));
        }

        let (expected, updates) = decoded.catalogs(plan, &self.catalogs, true)?;
        disk::validate_local_catalogs(&expected, &record.primary)?;
        let result = self.publish(
            fence,
            record,
            raw,
            decoded,
            (expected, updates),
            started_unix_ms,
        );
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    pub(super) fn verify_directories(&self) -> Result<()> {
        if self.failed {
            return Err(unavailable(
                "history repair publication failed; reopen to recover",
            ));
        }
        self.directories.verify()
    }

    fn publish(
        &mut self,
        fence: &Fence,
        record: &CommitRecord,
        raw: &RawWrite,
        decoded: &mut Decoded<'_>,
        (expected, updates): ([Arc<Catalog>; 2], [Updates; 2]),
        started_unix_ms: u64,
    ) -> Result<()> {
        let plan = &record.plan;
        let ab = plan.epoch == 1;
        if self.progress.pending.is_none() {
            if ab {
                disk::write_raw(&self.fs, &self.root, plan, raw)?;
            }
            let mut next = self.progress.clone();
            next.fence = Some(fence.clone());
            next.pending = Some(commit_cut(record));
            if ab && next.started_unix_ms.is_none() {
                next.started_unix_ms = Some(started_unix_ms);
            }
            self.save(next)?;
        }

        let mut next = self.progress.clone();
        for (shard, update) in updates.iter().enumerate() {
            let store = &self.stores[shard];
            if let Some(key) = batch(self.config, plan, shard) {
                let lsn = store.ingest_replica(&mut decoded.batches[shard], key)?;
                store.wait_durable(lsn)?;
                next.sample_watermarks[shard] = Some(lsn);
            }
            store.record_metric_metadata(update)?;
        }
        if disk::catalogs(&self.stores)? != expected {
            return Err(ClusterError::corrupt(
                "history Store differs from the primary's catalog receipts",
            ));
        }
        next.through_sequence = plan.sequence;
        next.through_chain = record.chain;
        next.pending = None;
        next.input_bytes += plan.raw_len as u64;
        if ab {
            let installed = history::now_ms()
                .max(next.started_unix_ms.unwrap_or(0))
                .max(next.last_installed_unix_ms.unwrap_or(0));
            next.first_installed_unix_ms.get_or_insert(installed);
            next.last_installed_unix_ms = Some(installed);
            if plan.sequence == fence.sequence {
                next.completed_unix_ms = Some(installed);
            }
        }
        self.save(next)?;
        self.catalogs = expected;
        Ok(())
    }

    fn save(&mut self, next: Progress) -> Result<()> {
        self.directories.verify()?;
        write_progress(&self.fs, &self.root, &next)?;
        self.directories.verify()?;
        self.progress = next;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn test_stage_first(
        &mut self,
        fence: &Fence,
        record: &CommitRecord,
        raw: &RawWrite,
    ) {
        let plan = &record.plan;
        let mut decoded = Decoded::new(raw).unwrap();
        let mut progress = self.progress.clone();
        progress.fence = Some(fence.clone());
        progress.pending = Some(commit_cut(record));
        if plan.epoch == 1 {
            disk::write_raw(&self.fs, &self.root, plan, raw).unwrap();
            progress.started_unix_ms.get_or_insert_with(history::now_ms);
        }
        self.save(progress).unwrap();
        let lsn = self.stores[0]
            .ingest_replica(
                &mut decoded.batches[0],
                batch(self.config, plan, 0).unwrap(),
            )
            .unwrap();
        self.stores[0].wait_durable(lsn).unwrap();
    }
}

fn verify_stores(
    fs: &RealFs,
    node: &Path,
    root: &Path,
    journal: &Journal,
    progress: &Progress,
    stores: &[Store<RealFs>; 2],
) -> Result<[Arc<Catalog>; 2]> {
    let mut committed = [Arc::new(Catalog::default()), Arc::new(Catalog::default())];
    let mut expected = [Vec::new(), Vec::new()];
    let load = |record: &CommitRecord, previous: &[Arc<Catalog>; 2]| -> Result<_> {
        let archive = if record.plan.epoch == 1 { root } else { node };
        let raw = disk::read_raw(fs, archive, &record.plan)?;
        let decoded = Decoded::new(&raw)?;
        decoded.check(&record.plan, &raw)?;
        let catalogs = decoded.catalogs(&record.plan, previous, true)?.0;
        disk::validate_local_catalogs(&catalogs, &record.primary)?;
        Ok(catalogs)
    };
    for record in journal.iter().take(progress.through_sequence as usize) {
        committed = load(record, &committed)?;
        for (shard, list) in expected.iter_mut().enumerate() {
            list.extend(batch(journal.config, &record.plan, shard));
        }
    }
    let pending = progress
        .pending
        .as_ref()
        .and_then(|intent| journal.committed(intent.sequence));
    let projected = pending.map(|record| load(record, &committed)).transpose()?;
    for (shard, store) in stores.iter().enumerate() {
        let expected = &expected[shard];
        let allowed = pending.and_then(|record| batch(journal.config, &record.plan, shard));
        let actual = store.replica_receipts()?;
        let (prefix, tail) = actual
            .split_at_checked(expected.len())
            .ok_or_else(|| ClusterError::corrupt("history Store has missing batch receipts"))?;
        if !prefix
            .iter()
            .map(|entry| entry.batch)
            .eq(expected.iter().copied())
            || prefix.last().map(|entry| entry.last_lsn) != progress.sample_watermarks[shard]
            || match tail {
                [] => false,
                [entry] => Some(entry.batch) != allowed,
                _ => true,
            }
        {
            return Err(ClusterError::corrupt(
                "history Store receipts differ from the committed cut",
            ));
        }
        let actual = store.metric_metadata()?;
        if actual != committed[shard]
            && !(projected
                .as_ref()
                .is_some_and(|catalogs| actual == catalogs[shard])
                && (allowed.is_none() || !tail.is_empty()))
        {
            return Err(ClusterError::corrupt(
                "history Store metadata differs from the committed cut",
            ));
        }
    }
    Ok(committed)
}

fn cleanup(fs: &RealFs, root: &Path, journal: &Journal, progress: &Progress) -> Result<()> {
    for entry in fs.read_dir(root).map_err(io("list history repair root"))? {
        match entry.path.file_name().and_then(OsStr::to_str) {
            Some(PROGRESS | "shard-0" | "shard-1" | disk::RAW) => {}
            Some(PROGRESS_TMP) => {
                disk::check_file(&entry.path)?;
                fs.unlink(&entry.path)
                    .map_err(io("remove interrupted history progress"))?;
                fs.sync_dir(root)
                    .map_err(io("stabilize history progress cleanup"))?;
            }
            _ => {
                return Err(ClusterError::corrupt(
                    "unexpected file in history repair root",
                ))
            }
        }
    }

    let raw = root.join(disk::RAW);
    let published_ab = journal.fence.as_ref().map_or(0, |fence| fence.sequence);
    let next = progress.through_sequence + 1;
    let mut interrupted = Vec::new();
    for entry in fs.read_dir(&raw).map_err(io("list history raw archive"))? {
        disk::check_file(&entry.path)?;
        let name = entry.path.file_name().expect("archive child basename");
        match archive::parse_name(name) {
            Some(
                RawName::Loose(sequence)
                | RawName::Compressed(sequence)
                | RawName::Staged(sequence),
            ) if sequence <= published_ab && sequence <= progress.through_sequence => {
                continue;
            }
            Some(RawName::Loose(sequence)) if sequence == next && sequence <= published_ab => {
                if progress.pending.is_some() {
                    continue;
                }
                // The loose raw rename can survive a cut before publishing its intent.
                let record = journal.committed(sequence).expect("fenced AB record");
                disk::read_raw(fs, root, &record.plan)?;
            }
            Some(RawName::WriteTemp) => {}
            _ => {
                return Err(ClusterError::corrupt(
                    "unexpected file in history raw archive",
                ))
            }
        }
        interrupted.push(entry.path);
    }
    for path in interrupted {
        fs.unlink(&path)
            .map_err(io("remove interrupted history archive publication"))?;
    }
    fs.sync_dir(&raw)
        .map_err(io("stabilize history archive cleanup"))
}

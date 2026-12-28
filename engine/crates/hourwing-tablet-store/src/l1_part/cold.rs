// SPDX-License-Identifier: Apache-2.0
//! Opt-in archiving of sealed L1+ parts. Pass a part from
//! [`PersistentTabletPool::l1_parts`](crate::PersistentTabletPool::l1_parts) and the store root
//! to [`ColdTier::try_archive`] outside the pool lock. The job pins a read-only descriptor.
//! Its receipt identifies a verified copy, never authority to retire the local part.
//! For automatic selection, explicitly drive an [`ArchiveScheduler`] on a shared pool.
//! No catalog state changes. After restart, resubmit the locally retained part for its receipt.
//!
//! Each explicit constructor starts one archive worker. One job runs and at most one waits.
//! Dropping the tier closes the queue and the worker exits after draining accepted jobs.
//! Neither WAL writes nor ordinary reads consult this module. To bound encoded bodies even
//! after cache eviction, opt in with [`ColdTier::start_with_read_budget`]. Use
//! [`ColdTier::start_with_shared_read_budget`] to include receipt recovery, or
//! [`ColdTier::start_with_shared_body_budget`] to cover archive work as well.
//! Chain [`ColdTier::with_object_stats`] to count archive and recovery object
//! requests separately from ordinary cold reads.

mod cache_stats;
mod directory;
mod object_stats;
mod read_budget;
mod recover;
mod scheduler;
pub use cache_stats::ColdCacheStats;
pub use directory::DirectoryObjects;
pub use object_stats::{ColdObjectRequests, ColdObjectStats};
pub use read_budget::ColdReadBudgetStats;
pub use scheduler::{
    ArchiveBudget, ArchiveCompletion, ArchiveOutcome, ArchiveRound, ArchiveScheduler,
};
pub use scheduler::{ArchiveEvent, ArchiveRouteRound, ArchiveRoutes, ArchiveStop};
pub use scheduler::{
    ArchiveProgress, ArchiveRoundProgress, ArchiveRouteProgress, ArchiveRouteTotals,
};

use super::L1PartReader;
use crate::l1_part_filename;
use cache_stats::CacheStatsTracker;
use hourwing_faultfs::{read_exact_at, File, Fs, Metadata, Open, RealFile, RealFs};
use hourwing_tablet_contract::{ContractError, Result, ScopeId, SingleScopePartMeta, TabletId};
use object_stats::{GetPurpose, ObjectStatsTracker};
use parking_lot::Mutex;
use read_budget::{ArchiveAdmission, ReadBudget, ReadReservation};
use sha2::{digest::Output, Digest, Sha256};
use std::collections::VecDeque;
use std::io;
use std::path::Path;
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread;

/// Content identity returned only after the published object has been read back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchivedPart {
    tablet: TabletId,
    scope: ScopeId,
    part_id: u64,
    bytes: usize,
    digest: Output<Sha256>,
}

impl ArchivedPart {
    pub fn object_name(&self) -> String {
        format!(
            "l1-{:016x}-{:08x}-{:016x}-{:x}.part",
            self.tablet.0, self.scope.0, self.part_id, self.digest
        )
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Verify the complete object body, including length, before publishing it.
    pub fn verify(&self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() != self.bytes || Sha256::digest(bytes) != self.digest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "cold L1 digest mismatch",
            ));
        }
        Ok(())
    }
}

/// Immutable objects in one trusted store namespace. Implementations must validate the
/// staged bytes before atomic create, preserve an existing key, and reject short or
/// trailing data on GET. The worker verifies the winning object even on a duplicate.
pub trait PartObjects: Send + Sync + 'static {
    fn put_if_absent(&self, part: &ArchivedPart, bytes: &[u8]) -> io::Result<()>;
    fn get(&self, part: &ArchivedPart, dst: &mut [u8]) -> io::Result<()>;
}

struct Job {
    source: Arc<RealFile>,
    expected: SingleScopePartMeta,
    limit: usize,
    object_stats: ObjectStatsTracker,
    reply: SyncSender<Result<ArchivedPart>>,
}

pub struct ColdTier<S> {
    objects: Arc<S>,
    jobs: SyncSender<Job>,
    max_part_bytes: usize,
    cache: Arc<Mutex<Cache>>,
    fill: Mutex<()>,
    cache_stats_enabled: bool,
    object_stats: ObjectStatsTracker,
    read_budget: Option<Arc<ReadBudget>>,
}

impl<S: PartObjects> ColdTier<S> {
    /// Limit each encoded part independently of the resident cache budget. Archiving
    /// may hold a source and one readback buffer. Concurrent misses share a single
    /// fill slot. Decoded indexes and readers still in use are owned by their callers.
    ///
    /// Cache statistics are disabled by default; call
    /// [`ColdTier::start_with_cache_stats`] to opt in on an explicit cold-read instance.
    pub fn start(objects: S, max_part_bytes: usize, cache_bytes: usize) -> Result<Self> {
        Self::start_inner(objects, max_part_bytes, cache_bytes, false, None)
    }

    /// Start a [`ColdTier`] with bounded, label-free local cache statistics enabled
    /// for [`ColdTier::open`] and [`ColdTier::open_no_admit`]. Archive readbacks
    /// and receipt recovery remain excluded from cache counters.
    pub fn start_with_cache_stats(
        objects: S,
        max_part_bytes: usize,
        cache_bytes: usize,
    ) -> Result<Self> {
        Self::start_inner(objects, max_part_bytes, cache_bytes, true, None)
    }

    fn start_inner(
        objects: S,
        max_part_bytes: usize,
        cache_bytes: usize,
        cache_stats_enabled: bool,
        archive_budget: Option<Arc<ReadBudget>>,
    ) -> Result<Self> {
        if max_part_bytes < super::L1_FOOTER_LEN {
            return Err(ContractError::InvalidArgument(
                "cold part limit below footer size",
            ));
        }
        let objects = Arc::new(objects);
        let worker = objects.clone();
        let cache = Arc::new(Mutex::new(Cache::new(cache_bytes, cache_stats_enabled)));
        let admission = archive_budget.as_ref().map(|budget| ArchiveAdmission {
            budget: budget.clone(),
            cache: cache.clone(),
        });
        let (jobs, pending) = mpsc::sync_channel::<Job>(1);
        thread::Builder::new()
            .name("l1-archive".into())
            .spawn(move || {
                for job in pending {
                    let result = archive(&*worker, &job, admission.as_ref());
                    let _ = job.reply.send(result);
                }
            })
            .map_err(storage_error)?;
        Ok(Self {
            objects,
            jobs,
            max_part_bytes,
            cache,
            fill: Mutex::new(()),
            cache_stats_enabled,
            object_stats: ObjectStatsTracker::default(),
            read_budget: archive_budget,
        })
    }

    /// Pin the canonical local file now. Never wait for queue space or object I/O.
    /// A rejected or failed job can be resubmitted with the same catalog entry.
    pub fn try_archive(
        &self,
        root: &Path,
        expected: SingleScopePartMeta,
    ) -> Result<Receiver<Result<ArchivedPart>>> {
        let path = root.join(l1_part_filename(expected.part_id));
        let source = RealFs::default()
            .open(&path, Open::READ)
            .map_err(storage_error)?;
        self.try_enqueue(Arc::new(source), expected, self.max_part_bytes)?
            .ok_or_else(|| ContractError::StorageIo("cold archive queue full".into()))
    }

    // Share admission with the scheduler. Charge and read the same descriptor, even
    // if the name is replaced after admission. Growth cannot exceed the reservation.
    fn try_enqueue(
        &self,
        source: Arc<RealFile>,
        expected: SingleScopePartMeta,
        limit: usize,
    ) -> Result<Option<Receiver<Result<ArchivedPart>>>> {
        let (reply, receipt) = mpsc::sync_channel(1);
        match self.jobs.try_send(Job {
            source,
            expected,
            limit: limit.min(self.max_part_bytes),
            object_stats: self.object_stats.clone(),
            reply,
        }) {
            Ok(()) => Ok(Some(receipt)),
            Err(TrySendError::Full(_)) => Ok(None),
            Err(TrySendError::Disconnected(_)) => Err(ContractError::StorageIo(
                "cold archive worker stopped".into(),
            )),
        }
    }

    /// Open an archived copy using the ordinary L1 range and watermark reader.
    /// Callers retain responsibility for catalog visibility and route authorization.
    pub fn open(
        &self,
        part: &ArchivedPart,
        expected: &SingleScopePartMeta,
    ) -> Result<L1PartReader<ReadOnlyPart>> {
        self.load(part, expected, true)
    }

    /// Like [`Self::open`] for one-off scans. Hits reuse and refresh cached
    /// parts. A miss fetches and verifies the whole object without inserting
    /// it or counting a cache budget bypass. A later miss fetches it again.
    ///
    /// A configured read budget still applies until the reader drops. Under
    /// memory pressure, reserving the body can evict idle entries before GET
    /// or fail if there is insufficient space.
    pub fn open_no_admit(
        &self,
        part: &ArchivedPart,
        expected: &SingleScopePartMeta,
    ) -> Result<L1PartReader<ReadOnlyPart>> {
        self.load(part, expected, false)
    }

    pub fn cached_bytes(&self) -> usize {
        self.cache.lock().used
    }

    /// Change the resident cache limit in bytes, immediately evicting the least
    /// recently used parts until they fit. Zero disables retention. Live readers
    /// keep their bodies and any shared budget charges until the last owner drops.
    ///
    /// This never waits for the fill slot or performs object I/O. An in-flight
    /// GET uses the limit in effect when it finishes. With statistics enabled,
    /// trimming counts as eviction and an oversized fill counts as a bypass.
    pub fn set_cache_budget(&self, cache_bytes: usize) {
        let mut cache = self.cache.lock();
        cache.budget = cache_bytes;
        cache.trim_to(cache_bytes);
    }

    /// Return a point-in-time snapshot of local cache statistics when constructed
    /// with [`ColdTier::start_with_cache_stats`] or any of the body or read budget
    /// constructors, or `None` when disabled.
    ///
    /// Reading the snapshot acquires only the cache mutex and never blocks on an
    /// in-flight object download holding the fill slot.
    pub fn cache_stats(&self) -> Option<ColdCacheStats> {
        if !self.cache_stats_enabled {
            return None;
        }
        self.cache.lock().stats_snapshot()
    }

    fn load(
        &self,
        part: &ArchivedPart,
        expected: &SingleScopePartMeta,
        admit_on_miss: bool,
    ) -> Result<L1PartReader<ReadOnlyPart>> {
        if (part.tablet, part.scope, part.part_id)
            != (expected.tablet_id, expected.scope_id, expected.part_id)
        {
            return Err(ContractError::CorruptFormat("cold L1 identity mismatch"));
        }
        if part.bytes > self.max_part_bytes {
            return Err(ContractError::InvalidArgument(
                "cold part exceeds byte limit",
            ));
        }
        let mut wait_guard = {
            let mut cache = self.cache.lock();
            if let Some(hit) = cache.lookup_hot(part) {
                drop(cache);
                return hit.into_reader(expected);
            }
            FillWaitGuard {
                cache: &self.cache,
                active: cache.begin_fill_wait(),
            }
        };
        // A stalled download cannot block hits. Recheck after another fill completes.
        let fill = self.fill.lock();
        let reservation = {
            let mut cache = self.cache.lock();
            if wait_guard.active {
                cache.end_fill_wait();
                wait_guard.active = false;
            }
            if let Some(hit) = cache.lookup_after_fill(part) {
                drop(cache);
                drop(fill);
                return hit.into_reader(expected);
            }
            self.read_budget
                .as_ref()
                .map(|budget| budget.reserve(&mut cache, part.bytes))
                .transpose()?
        };
        let bytes = match fetch_for_cache(&*self.objects, part) {
            Ok(bytes) => bytes,
            Err(err) => {
                if self.cache_stats_enabled {
                    match &err {
                        LoadFetchError::Alloc(_) => {}
                        LoadFetchError::GetIo(_) => self.cache.lock().record_get_failure(),
                        LoadFetchError::Verify(_) => self.cache.lock().record_verify_failure(),
                    }
                }
                return Err(storage_error(err.into_io()));
            }
        };
        let data = ReadOnlyPart::new(bytes, reservation);
        if self.read_budget.is_some() {
            // A fresh budgeted fill must pass the reader checks before the cache
            // can pin it. A catalog mismatch is still a successful, verified GET.
            let reader = data.clone().into_reader(expected);
            self.cache
                .lock()
                .finish_fetch(part, (admit_on_miss && reader.is_ok()).then_some(&data));
            return reader;
        }
        self.cache
            .lock()
            .finish_fetch(part, admit_on_miss.then_some(&data));
        drop(fill);
        data.into_reader(expected)
    }
}

struct FillWaitGuard<'a> {
    cache: &'a Mutex<Cache>,
    active: bool,
}

impl Drop for FillWaitGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.cache.lock().end_fill_wait();
        }
    }
}

enum LoadFetchError {
    Alloc(io::Error),
    GetIo(io::Error),
    Verify(io::Error),
}

impl LoadFetchError {
    fn into_io(self) -> io::Error {
        match self {
            Self::Alloc(err) | Self::GetIo(err) | Self::Verify(err) => err,
        }
    }
}

fn storage_error(err: io::Error) -> ContractError {
    match err.kind() {
        io::ErrorKind::InvalidData => ContractError::CorruptFormat("invalid cold L1 object"),
        _ => ContractError::StorageIo(format!("cold L1: {err}")),
    }
}

fn buffer(len: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len).map_err(io::Error::other)?;
    bytes.resize(len, 0);
    Ok(bytes)
}

fn fetch_for_cache(
    objects: &impl PartObjects,
    part: &ArchivedPart,
) -> std::result::Result<Vec<u8>, LoadFetchError> {
    let mut bytes = buffer(part.bytes).map_err(LoadFetchError::Alloc)?;
    get_verified(objects, part, &mut bytes)?;
    Ok(bytes)
}

fn get_verified(
    objects: &impl PartObjects,
    part: &ArchivedPart,
    bytes: &mut [u8],
) -> std::result::Result<(), LoadFetchError> {
    if let Err(err) = objects.get(part, bytes) {
        return Err(if err.kind() == io::ErrorKind::InvalidData {
            LoadFetchError::Verify(err)
        } else {
            LoadFetchError::GetIo(err)
        });
    }
    part.verify(bytes).map_err(LoadFetchError::Verify)
}

fn download(objects: &impl PartObjects, part: &ArchivedPart) -> io::Result<Vec<u8>> {
    fetch_for_cache(objects, part).map_err(LoadFetchError::into_io)
}

fn checked_source_len(len: u64, limit: usize) -> Result<usize> {
    if len > limit as u64 {
        return Err(ContractError::InvalidArgument(
            "cold part exceeds byte limit",
        ));
    }
    Ok(len as usize)
}

fn source_len(source: &RealFile, limit: usize) -> Result<usize> {
    checked_source_len(source.metadata().map_err(storage_error)?.len, limit)
}

fn verified_source(
    source: &RealFile,
    expected: &SingleScopePartMeta,
    limit: usize,
) -> Result<(ArchivedPart, ReadOnlyPart)> {
    read_verified_source(source, expected, source_len(source, limit)?)
}

// Derive the candidate key from exactly the admitted bytes. Never resize on
// growth. Both callers must verify the object before returning a receipt.
fn read_verified_source(
    source: &RealFile,
    expected: &SingleScopePartMeta,
    len: usize,
) -> Result<(ArchivedPart, ReadOnlyPart)> {
    let mut bytes = buffer(len).map_err(storage_error)?;
    read_exact_at(source, &mut bytes, 0).map_err(storage_error)?;
    if source.metadata().map_err(storage_error)?.len != len as u64 {
        return Err(ContractError::CorruptFormat("cold source length changed"));
    }

    // Validate exactly the immutable bytes used to derive the key, including data pages
    // and exemplars that opening the footer/index alone would leave unchecked.
    let data = ReadOnlyPart::new(bytes, None);
    let reader = L1PartReader::open(data.clone())?;
    reader.verify_v1_meta(expected)?;
    let mut scratch = Vec::new();
    for page in reader.pages() {
        reader.read_page(page, &mut scratch)?;
    }
    drop(scratch);
    reader.visit_exemplars(|_| Ok(()))?;
    drop(reader);
    let bytes = data.0.bytes.as_slice();
    let part = ArchivedPart {
        tablet: expected.tablet_id,
        scope: expected.scope_id,
        part_id: expected.part_id,
        bytes: bytes.len(),
        digest: Sha256::digest(bytes),
    };
    Ok((part, data))
}

fn archive(
    objects: &impl PartObjects,
    job: &Job,
    admission: Option<&ArchiveAdmission>,
) -> Result<ArchivedPart> {
    let len = source_len(&job.source, job.limit)?;
    // Keep both slots through retries. Each readback drops before another PUT,
    // and the source drops before this guard on every return path.
    let _reservation = admission.map(|budget| budget.reserve(len)).transpose()?;
    let (part, data) = read_verified_source(&job.source, &job.expected, len)?;
    let bytes = data.0.bytes.as_slice();
    // An I/O error can mean that CREATE succeeded but the response was lost.
    // Retry once with exactly the same key and bytes, never replace an existing key.
    let publish = || {
        job.object_stats.put_if_absent(objects, &part, bytes)?;
        job.object_stats
            .download(objects, &part, GetPurpose::Archive)
            .map(drop)
    };
    match publish() {
        Err(e) if e.kind() != io::ErrorKind::InvalidData => publish().map_err(storage_error)?,
        result => result.map_err(storage_error)?,
    }
    job.object_stats.archive_receipt();
    Ok(part)
}

struct Cache {
    budget: usize,
    used: usize,
    entries: VecDeque<(ArchivedPart, ReadOnlyPart)>,
    stats: Option<CacheStatsTracker>,
}

impl Cache {
    fn new(budget: usize, stats_enabled: bool) -> Self {
        Self {
            budget,
            used: 0,
            entries: VecDeque::new(),
            stats: stats_enabled.then(CacheStatsTracker::default),
        }
    }

    fn lookup(&mut self, part: &ArchivedPart) -> Option<ReadOnlyPart> {
        let pos = self.entries.iter().position(|(key, _)| key == part)?;
        let entry = self.entries.remove(pos)?;
        let hit = entry.1.clone();
        self.entries.push_back(entry);
        Some(hit)
    }

    fn lookup_hot(&mut self, part: &ArchivedPart) -> Option<ReadOnlyPart> {
        let hit = self.lookup(part)?;
        if let Some(stats) = &mut self.stats {
            stats.record_hot_hit();
        }
        Some(hit)
    }

    fn lookup_after_fill(&mut self, part: &ArchivedPart) -> Option<ReadOnlyPart> {
        let hit = self.lookup(part)?;
        if let Some(stats) = &mut self.stats {
            stats.record_shared_fill_hit();
        }
        Some(hit)
    }

    fn begin_fill_wait(&mut self) -> bool {
        let Some(stats) = &mut self.stats else {
            return false;
        };
        stats.begin_fill_wait();
        true
    }

    fn end_fill_wait(&mut self) {
        if let Some(stats) = &mut self.stats {
            stats.end_fill_wait();
        }
    }

    fn finish_fetch(&mut self, part: &ArchivedPart, cacheable: Option<&ReadOnlyPart>) {
        let fetched_bytes = part.bytes as u64;
        if let Some(stats) = &mut self.stats {
            stats.record_fetch_success(fetched_bytes);
        }
        let Some(data) = cacheable else {
            return;
        };
        let size = data.0.bytes.capacity();
        if size > self.budget {
            if let Some(stats) = &mut self.stats {
                stats.record_budget_bypass(fetched_bytes);
            }
            return;
        }
        self.trim_to(self.budget - size);
        self.used += size;
        self.entries.push_back((part.clone(), data.clone()));
    }

    fn trim_to(&mut self, limit: usize) {
        while self.used > limit {
            let Some((_, evicted)) = self.entries.pop_front() else {
                return;
            };
            let evicted_bytes = evicted.0.bytes.capacity();
            self.used -= evicted_bytes;
            if let Some(stats) = &mut self.stats {
                stats.record_eviction(evicted_bytes as u64);
            }
        }
    }

    fn record_get_failure(&mut self) {
        if let Some(stats) = &mut self.stats {
            stats.record_get_failure();
        }
    }

    fn record_verify_failure(&mut self) {
        if let Some(stats) = &mut self.stats {
            stats.record_verify_failure();
        }
    }

    fn stats_snapshot(&self) -> Option<ColdCacheStats> {
        self.stats
            .as_ref()
            .map(|stats| stats.snapshot(self.budget, self.used, self.entries.len()))
    }
}

/// A pinned, immutable object body. Eviction never invalidates a live reader.
#[derive(Clone)]
pub struct ReadOnlyPart(Arc<PartBody>);

struct PartBody {
    // Fields drop in order. Free the buffer before returning its reservation.
    bytes: Vec<u8>,
    _reservation: Option<ReadReservation>,
}

impl ReadOnlyPart {
    fn new(bytes: Vec<u8>, reservation: Option<ReadReservation>) -> Self {
        Self(Arc::new(PartBody {
            bytes,
            _reservation: reservation,
        }))
    }

    fn into_reader(self, expected: &SingleScopePartMeta) -> Result<L1PartReader<Self>> {
        let reader = L1PartReader::open(self)?;
        reader.verify_v1_meta(expected)?;
        Ok(reader)
    }
}

impl File for ReadOnlyPart {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let bytes = &self.0.bytes;
        let start = offset.min(bytes.len() as u64) as usize;
        let n = buf.len().min(bytes.len() - start);
        buf[..n].copy_from_slice(&bytes[start..start + n]);
        Ok(n)
    }

    fn metadata(&self) -> io::Result<Metadata> {
        Ok(Metadata {
            len: self.0.bytes.len() as u64,
            is_dir: false,
            inode: 0,
        })
    }

    fn write_at(&self, _: &[u8], _: u64) -> io::Result<usize> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
    fn append(&self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
    fn set_len(&self, _: u64) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
    fn fallocate(&self, _: u64, _: u64) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
    fn sync_data(&self) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
    fn sync_all(&self) -> io::Result<()> {
        Err(io::ErrorKind::PermissionDenied.into())
    }
}

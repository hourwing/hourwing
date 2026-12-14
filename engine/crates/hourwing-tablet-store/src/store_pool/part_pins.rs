// SPDX-License-Identifier: Apache-2.0

//! Pool-wide part pinning and bounded open file-descriptor cache.
//!
//! Read views (`SelectedReadView`, `ExemplarReadView`, `RateReadView`, and
//! `DiskCommittedReadView`) pin logical part paths via [`PartPinRegistry::pin`]
//! instead of eagerly opening one OS file descriptor per overlapping part.
//! Obsolete part unlinks check [`PartPinRegistry::partition_obsolete_parts`]
//! and defer unlinking any pinned path until its last reader drops.
//!
//! Underlying `F::File` handles are opened lazily on demand and shared through
//! a pool-wide LRU capped at `DEFAULT_MAX_OPEN_PART_FDS` (64), bounding total
//! open part descriptors across all tablets and concurrent queries on a node.

use hashbrown::{HashMap, HashSet};
use hourwing_faultfs::{File, Fs, Metadata, Open};
use parking_lot::Mutex;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Pool-wide ceiling on simultaneously cached open part file descriptors across
/// all tablets and concurrent read views.
pub(crate) const DEFAULT_MAX_OPEN_PART_FDS: usize = 64;

#[derive(Default)]
struct PinState {
    pins: HashMap<PathBuf, usize>,
    deferred_unlinks: HashSet<PathBuf>,
}

struct FdLru<Fl> {
    max_entries: usize,
    clock: u64,
    entries: HashMap<PathBuf, (u64, Arc<Fl>)>,
}

impl<Fl> FdLru<Fl> {
    fn new(max_entries: usize) -> Self {
        let cap = max_entries.max(1);
        Self {
            max_entries: cap,
            clock: 0,
            entries: HashMap::with_capacity(cap),
        }
    }

    fn get(&mut self, path: &Path) -> Option<Arc<Fl>> {
        let entry = self.entries.get_mut(path)?;
        self.clock = self.clock.wrapping_add(1);
        entry.0 = self.clock;
        Some(Arc::clone(&entry.1))
    }

    fn insert(&mut self, path: PathBuf, file: Arc<Fl>) -> Option<Arc<Fl>> {
        self.clock = self.clock.wrapping_add(1);
        let tick = self.clock;
        if let Some(existing) = self.entries.get_mut(&path) {
            existing.0 = tick;
            let old = std::mem::replace(&mut existing.1, file);
            return Some(old);
        }
        let evicted = if self.entries.len() >= self.max_entries {
            let lru_key = self
                .entries
                .iter()
                .min_by_key(|(_, (t, _))| *t)
                .map(|(k, _)| k.clone());
            lru_key.and_then(|k| self.entries.remove(&k).map(|(_, f)| f))
        } else {
            None
        };
        self.entries.insert(path, (tick, file));
        evicted
    }

    fn evict(&mut self, path: &Path) -> Option<Arc<Fl>> {
        self.entries.remove(path).map(|(_, f)| f)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Shared registry owned by [`super::PersistentTabletPool`] that pins live read
/// parts against premature unlink and bounds cached open OS file descriptors.
pub(crate) struct PartPinRegistry<F: Fs> {
    fs: Arc<F>,
    root: PathBuf,
    state: Mutex<PinState>,
    cache: Mutex<FdLru<F::File>>,
}

impl<F: Fs> PartPinRegistry<F> {
    pub(crate) fn new(fs: Arc<F>, root: PathBuf, max_open_fds: usize) -> Self {
        Self {
            fs,
            root,
            state: Mutex::new(PinState::default()),
            cache: Mutex::new(FdLru::new(max_open_fds)),
        }
    }

    /// Pin `path` for the lifetime of the returned [`PartHandle`]. Does not open
    /// an OS file descriptor until the handle is actually read.
    pub(crate) fn pin(self: &Arc<Self>, path: PathBuf) -> PartHandle<F> {
        {
            let mut state = self.state.lock();
            *state.pins.entry(path.clone()).or_insert(0) += 1;
        }
        PartHandle::Pooled(PooledPartFile {
            registry: Arc::clone(self),
            path,
        })
    }

    /// Separate `parts` into paths that can be unlinked right now versus paths
    /// pinned by active read views whose unlink must be deferred until their
    /// last handle drops. Evicts unpinned obsolete paths from the FD cache so
    /// unlinking releases their inodes immediately.
    pub(crate) fn partition_obsolete_parts(&self, parts: &[PathBuf]) -> Vec<PathBuf> {
        if parts.is_empty() {
            return Vec::new();
        }
        let mut ready = Vec::with_capacity(parts.len());
        {
            let mut state = self.state.lock();
            for path in parts {
                if state.pins.get(path).copied().unwrap_or(0) > 0 {
                    state.deferred_unlinks.insert(path.clone());
                } else {
                    ready.push(path.clone());
                }
            }
        }
        if !ready.is_empty() {
            let mut evicted = Vec::with_capacity(ready.len());
            {
                let mut cache = self.cache.lock();
                for path in &ready {
                    if let Some(handle) = cache.evict(path) {
                        evicted.push(handle);
                    }
                }
            }
            drop(evicted);
        }
        ready
    }

    fn open_cached(&self, path: &Path) -> io::Result<Arc<F::File>> {
        if let Some(handle) = self.cache.lock().get(path) {
            return Ok(handle);
        }
        let opened = Arc::new(self.fs.open(path, Open::READ)?);
        let evicted = self
            .cache
            .lock()
            .insert(path.to_path_buf(), Arc::clone(&opened));
        drop(evicted);
        Ok(opened)
    }

    fn release_pin(&self, path: &Path) {
        let should_unlink = {
            let mut state = self.state.lock();
            let remaining = match state.pins.get_mut(path) {
                Some(count) => {
                    *count = count.saturating_sub(1);
                    *count
                }
                None => 0,
            };
            if remaining == 0 {
                state.pins.remove(path);
                state.deferred_unlinks.remove(path)
            } else {
                false
            }
        };
        if should_unlink {
            let evicted = self.cache.lock().evict(path);
            drop(evicted);
            if self.fs.unlink(path).is_ok() {
                let _ = self.fs.sync_dir(&self.root);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn cached_fd_count(&self) -> usize {
        self.cache.lock().len()
    }

    #[cfg(test)]
    pub(crate) fn pinned_part_count(&self) -> usize {
        self.state.lock().pins.len()
    }

    #[cfg(test)]
    pub(crate) fn deferred_unlink_count(&self) -> usize {
        self.state.lock().deferred_unlinks.len()
    }
}

pub(crate) struct PooledPartFile<F: Fs> {
    registry: Arc<PartPinRegistry<F>>,
    path: PathBuf,
}

impl<F: Fs> Drop for PooledPartFile<F> {
    fn drop(&mut self) {
        self.registry.release_pin(&self.path);
    }
}

/// Read-only part file handle backed either by an eager `F::File` (for direct
/// unit-test view construction) or a lazy, pool-bounded [`PooledPartFile`].
pub(crate) enum PartHandle<F: Fs> {
    #[cfg(test)]
    Eager(F::File),
    Pooled(PooledPartFile<F>),
}

fn read_only_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "pooled part handle is read-only",
    )
}

impl<F: Fs> File for PartHandle<F> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.read_at(buf, offset),
            Self::Pooled(pooled) => pooled
                .registry
                .open_cached(&pooled.path)?
                .read_at(buf, offset),
        }
    }

    #[allow(unused_variables)]
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.write_at(buf, offset),
            Self::Pooled(_) => Err(read_only_error()),
        }
    }

    #[allow(unused_variables)]
    fn append(&self, buf: &[u8]) -> io::Result<usize> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.append(buf),
            Self::Pooled(_) => Err(read_only_error()),
        }
    }

    #[allow(unused_variables)]
    fn set_len(&self, len: u64) -> io::Result<()> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.set_len(len),
            Self::Pooled(_) => Err(read_only_error()),
        }
    }

    #[allow(unused_variables)]
    fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.fallocate(offset, len),
            Self::Pooled(_) => Err(read_only_error()),
        }
    }

    fn sync_data(&self) -> io::Result<()> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.sync_data(),
            Self::Pooled(_) => Err(read_only_error()),
        }
    }

    fn sync_all(&self) -> io::Result<()> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.sync_all(),
            Self::Pooled(_) => Err(read_only_error()),
        }
    }

    fn metadata(&self) -> io::Result<Metadata> {
        match self {
            #[cfg(test)]
            Self::Eager(file) => file.metadata(),
            Self::Pooled(pooled) => pooled.registry.open_cached(&pooled.path)?.metadata(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hourwing_faultfs::{read_exact_at, write_all_at, CrashFs};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingFile<Fl> {
        inner: Fl,
        open_count: Arc<AtomicUsize>,
    }

    impl<Fl> Drop for CountingFile<Fl> {
        fn drop(&mut self) {
            self.open_count.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl<Fl: File> File for CountingFile<Fl> {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
            self.inner.read_at(buf, offset)
        }
        fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
            self.inner.write_at(buf, offset)
        }
        fn append(&self, buf: &[u8]) -> io::Result<usize> {
            self.inner.append(buf)
        }
        fn set_len(&self, len: u64) -> io::Result<()> {
            self.inner.set_len(len)
        }
        fn fallocate(&self, offset: u64, len: u64) -> io::Result<()> {
            self.inner.fallocate(offset, len)
        }
        fn sync_data(&self) -> io::Result<()> {
            self.inner.sync_data()
        }
        fn sync_all(&self) -> io::Result<()> {
            self.inner.sync_all()
        }
        fn metadata(&self) -> io::Result<Metadata> {
            self.inner.metadata()
        }
    }

    struct CountingFs {
        inner: CrashFs,
        open_now: Arc<AtomicUsize>,
        open_peak: Arc<AtomicUsize>,
    }

    impl Fs for CountingFs {
        type File = CountingFile<<CrashFs as Fs>::File>;

        fn open(&self, path: &Path, flags: Open) -> io::Result<Self::File> {
            let inner = self.inner.open(path, flags)?;
            let now = self.open_now.fetch_add(1, Ordering::SeqCst) + 1;
            self.open_peak.fetch_max(now, Ordering::SeqCst);
            Ok(CountingFile {
                inner,
                open_count: Arc::clone(&self.open_now),
            })
        }

        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.inner.rename(from, to)
        }
        fn unlink(&self, path: &Path) -> io::Result<()> {
            self.inner.unlink(path)
        }
        fn mkdir(&self, path: &Path) -> io::Result<()> {
            self.inner.mkdir(path)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<hourwing_faultfs::DirEntry>> {
            self.inner.read_dir(path)
        }
        fn sync_dir(&self, path: &Path) -> io::Result<()> {
            self.inner.sync_dir(path)
        }
        fn metadata(&self, path: &Path) -> io::Result<Metadata> {
            self.inner.metadata(path)
        }
    }

    #[test]
    fn part_pin_registry_bounds_open_fds_and_defers_unlink_until_drop() {
        let base = CrashFs::new();
        let root = PathBuf::from("/parts");
        base.mkdir(&root).unwrap();
        let fs = Arc::new(CountingFs {
            inner: base.clone(),
            open_now: Arc::new(AtomicUsize::new(0)),
            open_peak: Arc::new(AtomicUsize::new(0)),
        });

        let part_count = 160usize;
        let max_fds = 16usize;
        let mut paths = Vec::with_capacity(part_count);
        for i in 0..part_count {
            let path = root.join(format!("l1-{i:016x}.part"));
            let file = base.open(&path, Open::NEW).unwrap();
            write_all_at(&file, &(i as u64).to_le_bytes(), 0).unwrap();
            file.sync_all().unwrap();
            paths.push(path);
        }
        base.sync_dir(&root).unwrap();

        let registry = Arc::new(PartPinRegistry::new(Arc::clone(&fs), root.clone(), max_fds));
        // Pin all 160 parts without opening any OS file descriptors.
        let handles: Vec<_> = paths.iter().cloned().map(|p| registry.pin(p)).collect();
        assert_eq!(fs.open_now.load(Ordering::SeqCst), 0);
        assert_eq!(registry.pinned_part_count(), part_count);

        // Concurrent compaction marks all 160 parts obsolete while pinned: none
        // may be unlinked yet.
        let ready = registry.partition_obsolete_parts(&paths);
        assert!(ready.is_empty());
        assert_eq!(registry.deferred_unlink_count(), part_count);

        // Reading every single pinned part succeeds while keeping live open FDs
        // strictly bounded at <= max_fds + 1 (at most 1 in-flight read + cache).
        for (i, handle) in handles.iter().enumerate() {
            let mut buf = [0u8; 8];
            read_exact_at(handle, &mut buf, 0).unwrap();
            assert_eq!(u64::from_le_bytes(buf), i as u64);
            assert!(registry.cached_fd_count() <= max_fds);
        }
        assert!(
            fs.open_peak.load(Ordering::SeqCst) <= max_fds + 1,
            "peak open FDs {} exceeded cap {}",
            fs.open_peak.load(Ordering::SeqCst),
            max_fds + 1
        );

        // Dropping all handles immediately evicts cached FDs and unlinks all
        // deferred obsolete parts.
        drop(handles);
        assert_eq!(registry.pinned_part_count(), 0);
        assert_eq!(registry.deferred_unlink_count(), 0);
        assert_eq!(registry.cached_fd_count(), 0);
        assert_eq!(fs.open_now.load(Ordering::SeqCst), 0);
        for path in &paths {
            assert!(
                base.metadata(path).is_err(),
                "deferred part {} should be unlinked after last pin dropped",
                path.display()
            );
        }
    }

    #[test]
    fn selected_read_view_bounds_open_fds_across_80_parts_and_defers_compaction_unlink() {
        use crate::compaction::l1_part_filename;
        use crate::store_pool::{
            OnlineMaintenance, PersistentTabletPool, TabletPoolConfig, TabletRegistration,
        };
        use hourwing_tablet_contract::coverage::{CoverageManifest, TimeRange};
        use hourwing_tablet_contract::engine::{NodeWriteBatch, TabletWriteSubBatch};
        use hourwing_tablet_contract::fence::TabletRole;
        use hourwing_tablet_contract::ids::{
            Epoch, OriginSeq, ReadWatermark, ScopeGroupId, ScopeId, SlotId, SlotRange, SubBatchId,
            TabletId, TabletSeq,
        };
        use hourwing_tablet_contract::series::CanonicalLabel;
        use hourwing_tablet_contract::TabletStorageEngine;
        use hourwing_tablet_contract::{SampleValue, SimClock};

        let base = CrashFs::new();
        base.set_limits(hourwing_faultfs::CrashLimits {
            max_file_bytes: 1 << 20,
            max_total_bytes: 64 << 20,
            max_nodes: 4096,
        });
        let fs = Arc::new(CountingFs {
            inner: base.clone(),
            open_now: Arc::new(AtomicUsize::new(0)),
            open_peak: Arc::new(AtomicUsize::new(0)),
        });
        let root = PathBuf::from("/pool-fd");
        let clock = Arc::new(SimClock::new(1_000));
        let mut config = TabletPoolConfig::default();
        // Prevent L1 merging while building 80 separate L1 parts.
        config.planner_config.max_parts_per_scope = 256;
        config.planner_config.min_merge_width = 256;
        config.planner_config.max_merge_width = 256;
        config.planner_config.max_l0_batch = 1;
        let pool = parking_lot::Mutex::new(
            PersistentTabletPool::open_shared(Arc::clone(&fs), &root, clock, config).unwrap(),
        );
        let tid = TabletId(1);
        let scope = ScopeId(2);
        let epoch = Epoch(1);
        let slots = SlotRange::new(0, 127).unwrap();
        let series_def = {
            let mut p = pool.lock();
            p.enable_catalog_v2();
            p.register_tablet(TabletRegistration::standard(
                ScopeGroupId::SHARED,
                tid,
                slots,
                epoch,
                TabletRole::Primary,
                CoverageManifest::new_full(ScopeGroupId::SHARED, tid, slots, epoch),
            ))
            .unwrap();
            let (def, _) = p
                .allocate_series(
                    tid,
                    scope,
                    SlotId(1),
                    vec![CanonicalLabel::new("__name__", "fd_bound_metric").unwrap()],
                    OriginSeq::ZERO,
                )
                .unwrap();
            def
        };
        let series_id = series_def.series_id;

        // Create 80 distinct L1 parts (exceeding DEFAULT_MAX_OPEN_PART_FDS = 64).
        let part_target = 80u64;
        let mut worker = OnlineMaintenance::default();
        let mut last_seq = TabletSeq::ZERO;
        for i in 1..=part_target {
            let ts = (i as i64) * 10_000;
            let seq = {
                let mut p = pool.lock();
                let outcome = p.submit_node_write_batch(NodeWriteBatch {
                    sub_batches: vec![TabletWriteSubBatch {
                        tablet_id: tid,
                        epoch,
                        scope_id: scope,
                        sub_batch_id: SubBatchId(u128::from(i)),
                        payload_sha256: [i as u8; 32],
                        series_defs: if i == 1 {
                            vec![series_def.clone()]
                        } else {
                            Vec::new()
                        },
                        samples: vec![(series_id, ts, SampleValue::Float(i as f64))],
                        exemplars: Vec::new(),
                    }],
                });
                let seq = outcome.results[0].as_ref().unwrap().receipt.tablet_seq;
                p.advance_committed_seq(tid, epoch, seq).unwrap();
                seq
            };
            last_seq = seq;
            // Two steps: checkpoint L0, then split L0 -> L1.
            worker.step(&pool).unwrap();
            worker.step(&pool).unwrap();
        }
        let l1_ids: Vec<u64> = pool.lock().tablets[&tid].l1_parts.keys().copied().collect();
        assert!(
            l1_ids.len() >= 75,
            "expected >= 75 L1 parts to exceed 64-FD cap, got {}",
            l1_ids.len()
        );

        // Open a SelectedReadView spanning all L1 parts and verify zero eager opens.
        let before_open = fs.open_now.load(Ordering::SeqCst);
        let full_window = TimeRange::inclusive(0, (part_target as i64 + 1) * 10_000).unwrap();
        let watermark = ReadWatermark::new(epoch, last_seq);
        let view = pool
            .lock()
            .open_selected_read_view(tid, scope, watermark, &[full_window])
            .unwrap();
        assert_eq!(
            fs.open_now.load(Ordering::SeqCst),
            before_open,
            "pinning 80 parts must not eagerly open OS file descriptors"
        );
        assert!(pool.lock().part_pins.pinned_part_count() >= 75);

        // Reset peak tracker around the scan + concurrent compaction.
        let wal_fds = fs.open_now.load(Ordering::SeqCst);
        fs.open_peak.store(wal_fds, Ordering::SeqCst);

        // Trigger aggressive compaction (merge L1 parts) while `view` is pinned!
        {
            let mut p = pool.lock();
            p.config.planner_config.max_parts_per_scope = 2;
            p.config.planner_config.min_merge_width = 2;
            p.config.planner_config.max_merge_width = 16;
        }
        let mut merged_any = false;
        for _ in 0..8 {
            let step = worker.step(&pool).unwrap();
            if step.l1_merges > 0 {
                merged_any = true;
            }
        }
        assert!(merged_any, "expected L1 merge compaction while view pinned");
        let after_ids: Vec<u64> = pool.lock().tablets[&tid].l1_parts.keys().copied().collect();
        let retired_ids: Vec<u64> = l1_ids
            .iter()
            .copied()
            .filter(|id| !after_ids.contains(id))
            .collect();
        assert!(
            !retired_ids.is_empty(),
            "expected some L1 parts retired by compaction"
        );
        assert!(
            pool.lock().part_pins.deferred_unlink_count() >= retired_ids.len(),
            "retired parts must remain deferred while view is pinned"
        );

        // Scan the pinned view AFTER compaction and verify all 80 points survive
        // while peak cached part FDs stay <= DEFAULT_MAX_OPEN_PART_FDS.
        let mut seen = Vec::new();
        view.visit_series(
            &[full_window],
            |_, out| out.push(full_window),
            std::convert::identity,
            |_, rows| {
                seen.extend(rows);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen.len(), part_target as usize);
        assert!(
            pool.lock().part_pins.cached_fd_count() <= DEFAULT_MAX_OPEN_PART_FDS,
            "cached part FDs exceeded pool ceiling"
        );

        // Once `view` is consumed and dropped, every deferred retired part file
        // is unlinked immediately.
        assert_eq!(pool.lock().part_pins.pinned_part_count(), 0);
        assert_eq!(pool.lock().part_pins.deferred_unlink_count(), 0);
        for id in retired_ids {
            let path = root.join(l1_part_filename(id));
            assert!(
                base.metadata(&path).is_err(),
                "deferred L1 part {} should be unlinked after view drop",
                path.display()
            );
        }
    }
}
